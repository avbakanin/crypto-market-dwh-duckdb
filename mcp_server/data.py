"""What the MCP server's tools answer, as plain functions over a Store (docs/mcp.md).

Two read-only sources, never the warehouse file (DuckDB lets one process hold it while
the pipeline writes):

    data/marts/<export_id>/        the newest complete export (manifest written last),
                                   loaded into an in-memory DuckDB, as the dashboard does
    data/signals/...               the morning's journals: screener text, forward log,
                                   candidate log, registry, instrument decisions

No tool takes SQL: each runs fixed queries with bound parameters. Answers are JSON-ready
dicts; a null value is left out of a record to keep answers short (a missing key means
null), floats carry 6 significant digits.
"""

from __future__ import annotations

import json
import math
import re
import threading
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from dashboard import data as marts
from dashboard.data import OPTIONAL_COLUMNS, REQUIRED_COLUMNS, Snapshot, SnapshotError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SYMBOL_RECENT = "mart_symbol_recent"
SYMBOL_DAYS_MAX = 120  # the mart's window
ENTRIES_MAX = 200
RULE_HASH = re.compile(r"[0-9a-f]{16}")
DAY = re.compile(r"\d{4}-\d{2}-\d{2}")

# Tables the tools read and the columns they filter or sort on. All optional: an export
# made before a table existed answers without it ("not in this export").
CONTRACT: dict[str, frozenset[str]] = {
    "dq_check_results": REQUIRED_COLUMNS["dq_check_results"],
    **OPTIONAL_COLUMNS,
    "mart_candidate_status": OPTIONAL_COLUMNS["mart_candidate_status"] | {"rule_hash"},
    "fct_candidate_entries": OPTIONAL_COLUMNS["fct_candidate_entries"] | {"rule_hash"},
    SYMBOL_RECENT: frozenset({"decision_date", "symbol", "turnover_rank"}),
}


class StoreError(Exception):
    """A question the data cannot answer: no export, unknown rule or symbol, bad date."""


# --- JSON --------------------------------------------------------------------------------


def jsonable(value: Any) -> Any:
    if value is None or value is pd.NaT:
        return None
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, Decimal):
        value = float(value)
    if isinstance(value, float):
        return None if math.isnan(value) or math.isinf(value) else float(f"{value:.6g}")
    if isinstance(value, pd.Timestamp) and value.tzinfo is None and value == value.normalize():
        return value.date().isoformat()  # a DATE column that went through pandas
    if isinstance(value, datetime) and value.tzinfo is not None:  # pd.Timestamp too
        return value.astimezone(UTC).isoformat()
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: v for k, v in ((k, jsonable(v)) for k, v in value.items()) if v is not None}
    if isinstance(value, list | tuple):
        return [jsonable(v) for v in value]
    return value


def records(df: pd.DataFrame | None) -> list[dict[str, Any]]:
    if df is None:
        return []
    return [jsonable(row) for row in df.to_dict("records")]


def rows(con: duckdb.DuckDBPyConnection, sql: str, params: Any = None) -> list[dict[str, Any]]:
    result = con.execute(sql, params)
    names = [d[0] for d in result.description]
    return [jsonable(dict(zip(names, row, strict=True))) for row in result.fetchall()]


# --- the store ---------------------------------------------------------------------------


@dataclass
class Store:
    """The project's data folders; the open export is reloaded when a newer one appears."""

    root: Path = PROJECT_ROOT
    _snapshot: Snapshot | None = field(default=None, init=False, repr=False)
    _con: duckdb.DuckDBPyConnection | None = field(default=None, init=False, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    @property
    def marts_dir(self) -> Path:
        return self.root / "data" / "marts"

    @property
    def signals_dir(self) -> Path:
        return self.root / "data" / "signals"

    def open(self) -> tuple[Snapshot, duckdb.DuckDBPyConnection]:
        """The newest complete export and a cursor on it (tools may run in threads)."""
        with self._lock:
            try:
                snapshot = marts.latest_snapshot(self.marts_dir, {}, CONTRACT)
            except SnapshotError as exc:
                raise StoreError(str(exc)) from exc
            if snapshot is None:
                raise StoreError(f"No complete mart export under {self.marts_dir}")
            if (
                self._con is None
                or self._snapshot is None
                or (snapshot.export_id != self._snapshot.export_id)
            ):
                try:
                    con = marts.open_snapshot(snapshot)
                except SnapshotError as exc:
                    raise StoreError(str(exc)) from exc
                if self._con is not None:
                    self._con.close()
                self._snapshot, self._con = snapshot, con
            return self._snapshot, self._con.cursor()

    def close(self) -> None:
        with self._lock:
            if self._con is not None:
                self._con.close()
            self._snapshot = self._con = None


def export_info(snapshot: Snapshot, now: datetime | None = None) -> dict[str, Any]:
    now = now or datetime.now(UTC)
    return {
        "export_id": snapshot.export_id,
        "exported_at": snapshot.exported_at.isoformat(),
        "age_hours": round(marts.snapshot_age(snapshot, now).total_seconds() / 3600, 1),
        "stale": marts.is_stale(snapshot, now),
    }


def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def table_or_note(snapshot: Snapshot, table: str) -> str | None:
    return None if table in snapshot.tables else f"{table} is not in export {snapshot.export_id}"


# --- today -------------------------------------------------------------------------------


def journal_days(store: Store) -> list[str]:
    days = {
        p.stem
        for folder in (store.signals_dir / "log", store.signals_dir / "screener")
        if folder.is_dir()
        for p in folder.iterdir()
        if DAY.fullmatch(p.stem)
    }
    return sorted(days)


def parse_day(day: str | None, store: Store) -> str:
    if day is None:
        days = journal_days(store)
        if not days:
            raise StoreError(f"No morning journal under {store.signals_dir}")
        return days[-1]
    try:
        return date.fromisoformat(day.strip()).isoformat()
    except ValueError as exc:
        raise StoreError(f"Not a date (YYYY-MM-DD): {day!r}") from exc


def rule_texts(store: Store) -> dict[str, str]:
    return {
        r["hash"]: r["text"]
        for r in read_jsonl(store.signals_dir / "candidates" / "registry.jsonl")
    }


FORWARD_KEYS = (
    "version", "status", "reason", "symbol", "side", "hedge_symbol", "hedge_side",
    "hedge_ratio", "stop_loss", "exit_time", "score", "open_positions_before",
)  # fmt: skip


def today(store: Store, day: str | None = None) -> dict[str, Any]:
    """The morning of a decision day (default: the newest journal): the message sent to
    Telegram (candidates, monitor, market context), the forward-test decisions and the
    candidates' entries in full."""
    d = parse_day(day, store)
    screener = store.signals_dir / "screener" / f"{d}.txt"
    log = read_json(store.signals_dir / "log" / f"{d}.json")
    cand = read_json(store.signals_dir / "candidates" / "log" / f"{d}.json")
    if log is None and cand is None and not screener.is_file():
        raise StoreError(f"No journal for {d}; days logged: {', '.join(journal_days(store)[-7:])}")
    texts = rule_texts(store)
    answer: dict[str, Any] = {
        "date": d,
        "morning_message": screener.read_text(encoding="utf-8") if screener.is_file() else None,
        "forward": None
        if log is None
        else {
            "context": log.get("context"),
            "decisions": [{k: x.get(k) for k in FORWARD_KEYS} for x in log.get("decisions", [])],
        },
        "candidates": None
        if cand is None
        else {
            "entry_time": cand.get("entry_time"),
            "with_entries": [
                {
                    "hash": r["hash"],
                    "text": texts.get(r["hash"]),
                    "p_edge": r.get("p_edge"),
                    "p_hit": r.get("p_hit"),
                    "expected_net": r.get("expected_net"),
                    "symbols": [e["symbol"] for e in r.get("entries", [])],
                }
                for r in cand.get("rules", [])
                if r.get("entries")
            ],
            "without_entries": sum(1 for r in cand.get("rules", []) if not r.get("entries")),
        },
    }
    try:
        snapshot, _ = store.open()
        answer["export"] = export_info(snapshot)
    except StoreError as exc:
        answer["export"] = str(exc)
    return jsonable(answer)


# --- candidates and one rule -------------------------------------------------------------


def candidates(store: Store) -> dict[str, Any]:
    """Every candidate rule with its paper record: state, posterior, history, realized."""
    snapshot, con = store.open()
    note = table_or_note(snapshot, "mart_candidate_status")
    return {
        "export": export_info(snapshot),
        "rules": []
        if note
        else rows(con, "SELECT * FROM mart_candidate_status ORDER BY registered_on, rule_text"),
        **({"note": note} if note else {}),
    }


def find_rule(
    store: Store, snapshot: Snapshot, con: duckdb.DuckDBPyConnection, query: str
) -> list[tuple[str, str]]:
    """(hash, text) of rules matching a hash or a piece of the rule's text: registered
    rules and those in the export."""
    known = rule_texts(store)
    if "mart_candidate_status" in snapshot.tables:
        sql = "SELECT rule_hash, rule_text FROM mart_candidate_status"
        known.update({r["rule_hash"]: r["rule_text"] for r in rows(con, sql)})
    q = query.strip().lower()
    if RULE_HASH.fullmatch(q):
        return [(q, known[q])] if q in known else []
    return sorted((h, t) for h, t in known.items() if q and q in t.lower())


def compact_instrument(decision: dict[str, Any]) -> dict[str, Any]:
    return {
        "instrument": decision.get("instrument"),
        "decided_on": decision.get("decided_on"),
        "compared": {
            name: {k: c.get(k) for k in ("mean_net", "hit_rate", "mae_p10", "qualifies")}
            for name, c in (decision.get("comparison") or {}).items()
        },
    }


def rule(store: Store, query: str, entries: int = 30) -> dict[str, Any]:
    """One candidate rule by hash or text: record, definition and history at registration,
    the instrument decision, its newest entries."""
    snapshot, con = store.open()
    found = find_rule(store, snapshot, con, query)
    if not found:
        raise StoreError(f"No candidate rule matches {query!r}; see the candidates tool")
    if len(found) > 1:
        return {"matches": [{"hash": h, "text": t} for h, t in found]}
    rule_hash, text = found[0]
    limit = max(1, min(int(entries), ENTRIES_MAX))
    registry = [
        r for r in read_jsonl(store.signals_dir / "candidates" / "registry.jsonl")
        if r["hash"] == rule_hash
    ]  # fmt: skip
    instrument = [
        r for r in read_jsonl(store.signals_dir / "candidates" / "instruments.jsonl")
        if r["hash"] == rule_hash
    ]  # fmt: skip
    status = (
        rows(con, "SELECT * FROM mart_candidate_status WHERE rule_hash = ?", [rule_hash])
        if "mart_candidate_status" in snapshot.tables
        else []
    )
    logged = (
        rows(
            con,
            "SELECT * EXCLUDE (rule_hash, rule_text) FROM fct_candidate_entries "
            "WHERE rule_hash = ? ORDER BY decision_date DESC, symbol LIMIT ?",
            [rule_hash, limit],
        )
        if "fct_candidate_entries" in snapshot.tables
        else []
    )
    reg = registry[-1] if registry else {}
    return jsonable(
        {
            "export": export_info(snapshot),
            "hash": rule_hash,
            "text": text,
            "status": status[0] if status else None,
            "registered": {k: reg.get(k) for k in ("registered_on", "definition", "history")}
            if reg
            else None,
            "instrument": compact_instrument(instrument[-1]) if instrument else None,
            "entries": logged,
        }
    )


# --- monitor and data quality ------------------------------------------------------------


def monitor(store: Store) -> dict[str, Any]:
    """The monitor's view: forward versions and candidates (predicted vs realized, lag,
    missed days), alerts in force, the most drifted features, forward-test results."""
    snapshot, con = store.open()
    drift = records(marts.monitor_drift(con, snapshot))
    return {
        "export": export_info(snapshot),
        "subjects": records(marts.monitor_subjects(con, snapshot)),
        "alerts": records(marts.monitor_alerts(con, snapshot)),
        "drift_top": [r for r in drift if r.get("is_alert")] or drift[:10],
        "forward_performance": records(marts.signal_performance(con, snapshot)),
    }


def dq(store: Store) -> dict[str, Any]:
    """Freshness and data quality: the export's age, data as of, the newest full build's
    check counts, every check not passing, and how far each dataset reaches."""
    snapshot, con = store.open()
    answer: dict[str, Any] = {"export": export_info(snapshot)}
    as_of = marts.data_as_of(con, snapshot)
    answer["data_as_of"] = as_of
    if "dq_check_results" in snapshot.tables:
        answer["latest_build"] = marts.latest_build(con)
        checks = marts.check_status(con)  # a check gone from the project keeps its last row
        problems = checks.loc[(checks["status"] != "pass") & checks["in_latest_build"]]
        answer["not_passing"] = records(
            problems.drop(columns=["failures_relation", "in_latest_build", "logged_at"])
        )
    answer["coverage"] = records(marts.coverage(con, snapshot))
    return jsonable(answer)


# --- one symbol --------------------------------------------------------------------------


def normalize_symbol(symbol: str) -> str:
    s = re.sub(r"[^A-Z0-9]", "", symbol.upper())
    if not s:
        raise StoreError(f"Not a symbol: {symbol!r}")
    return s if s.endswith("USDT") else s + "USDT"


def symbol(store: Store, name: str, days: int = 30) -> dict[str, Any]:
    """A coin's recent days as the morning runs saw them (newest first), its candidate
    entries and its forward-test decisions."""
    snapshot, con = store.open()
    note = table_or_note(snapshot, SYMBOL_RECENT)
    if note:
        raise StoreError(note)
    s = normalize_symbol(name)
    limit = max(1, min(int(days), SYMBOL_DAYS_MAX))
    recent = rows(
        con,
        f"SELECT * EXCLUDE (symbol) FROM {SYMBOL_RECENT} WHERE symbol = ? "
        "ORDER BY decision_date DESC LIMIT ?",
        [s, limit],
    )
    if not recent:
        raise StoreError(f"{s} was not a top-100 member in the last {SYMBOL_DAYS_MAX} days")
    entries = (
        rows(
            con,
            "SELECT decision_date, rule_hash, rule_text, side, horizon_days, p_edge, p_hit, "
            "is_closed, net_return, mae, mfe FROM fct_candidate_entries WHERE symbol = ? "
            "ORDER BY decision_date DESC, rule_text LIMIT ?",
            [s, ENTRIES_MAX],
        )
        if "fct_candidate_entries" in snapshot.tables
        else []
    )
    forward = records(marts.signal_log(con, snapshot))
    return jsonable(
        {
            "export": export_info(snapshot),
            "symbol": s,
            "days": recent,
            "candidate_entries": entries,
            "forward": [r for r in forward if s in (r.get("symbol"), r.get("hedge_symbol"))],
        }
    )


# --- events ------------------------------------------------------------------------------

EVENT_LAST_MAX = 50
# The summary's columns worth relaying (mart_market_event_summary has more).
EVENT_SUMMARY_COLUMNS = (
    "grouping", "group_value", "symbol", "n_events", "abs_ret_4h", "base_abs_ret_4h",
    "ratio_abs_ret_4h", "abs_ret_24h", "base_abs_ret_24h", "ratio_abs_ret_24h",
    "up_share_24h", "ret_24h", "ret_24h_low", "ret_24h_high", "ret_72h", "survive_long_5x",
    "survive_short_5x", "survive_long_10x", "survive_short_10x", "base_survive_long_10x",
    "base_survive_short_10x",
)  # fmt: skip


def events(store: Store, event_type: str | None = None, last: int = 10) -> dict[str, Any]:
    """The event calendar: the next 45 days, what usually followed each type (BTC and ETH,
    every grouping), and the newest past events with outcome and reaction."""
    kinds = marts.EVENT_TYPES if event_type is None else (event_type.strip().upper(),)
    unknown = [k for k in kinds if k not in marts.EVENT_TYPES]
    if unknown:
        raise StoreError(
            f"Unknown event type {unknown[0]!r}: one of {', '.join(marts.EVENT_TYPES)}"
        )
    snapshot, con = store.open()
    if not marts.has_events(snapshot):
        raise StoreError(f"The event tables are not in export {snapshot.export_id}")
    now = datetime.now(UTC)
    last = max(1, min(last, EVENT_LAST_MAX))
    out: dict[str, Any] = {
        "export": export_info(snapshot),
        "notes": (
            "Context, not a signal. Windows start at the event's hour (08:30 releases: 30 "
            "minutes before). ratio_* = event median over the median of the same hours on "
            "30 ordinary weekdays before it. ret_24h_low/high = 95 % interval of the median "
            "(from 10 events). Surprise groups: the 2-year yield's move over the day, "
            "yields_up/yields_down = at least 5 bp."
        ),
        "upcoming": records(marts.upcoming_events(con, now)),
        "types": {},
    }
    columns = ", ".join(EVENT_SUMMARY_COLUMNS)
    for kind in kinds:
        summary = rows(
            con,
            f"SELECT {columns} FROM {marts.EVENT_SUMMARY} WHERE event_type = ? "
            "ORDER BY symbol, grouping <> 'all', grouping, group_value",
            [kind],
        )
        recent = rows(
            con,
            f"""
            SELECT e.event_time_utc, e.detail, e.outcome_text, e.dgs2_change_bp,
                   b.ret_1h AS btc_ret_1h, b.ret_4h AS btc_ret_4h, b.ret_24h AS btc_ret_24h,
                   b.ret_72h AS btc_ret_72h, h.ret_24h AS eth_ret_24h
            FROM {marts.EVENTS} AS e
            LEFT JOIN {marts.EVENT_WINDOWS} AS b ON b.event_id = e.event_id
                AND b.symbol = 'BTCUSDT' AND b.window_kind = 'event'
            LEFT JOIN {marts.EVENT_WINDOWS} AS h ON h.event_id = e.event_id
                AND h.symbol = 'ETHUSDT' AND h.window_kind = 'event'
            WHERE e.event_type = ? AND e.event_time_utc < ?
            ORDER BY e.event_time_utc DESC LIMIT ?
            """,
            [kind, now, last],
        )
        out["types"][kind] = {"summary": summary, "recent": recent}
    return out


# --- btc -----------------------------------------------------------------------------------


def btc(store: Store, cadence: str = "1d", horizon: str | None = None) -> dict[str, Any]:
    """The BTC track's tab (docs/btc_track.md): the newest daily and intraday state, and for
    one cadence and horizon what followed every decision (always long / short), the
    decisions in the quintile each feature is in now, and the leverage that survived."""
    cadence = cadence.strip().lower()
    if cadence not in marts.BTC_HORIZONS:
        raise StoreError(f"Unknown cadence {cadence!r}: one of {', '.join(marts.BTC_HORIZONS)}")
    choices = marts.BTC_HORIZONS[cadence]
    horizon = choices[-1] if horizon is None else horizon.strip().lower()
    if horizon not in choices:
        raise StoreError(f"Unknown horizon {horizon!r} for {cadence}: one of {', '.join(choices)}")
    snapshot, con = store.open()
    if not marts.has_btc(snapshot):
        raise StoreError(f"The BTC tables are not in export {snapshot.export_id}")
    situation = marts.btc_situation(con, cadence, horizon)
    return {
        "export": export_info(snapshot),
        "notes": (
            "Context, not a signal. BTCUSDT perpetual; history from 2015 spliced from "
            "Bitstamp and Binance spot (funding only from 2020). Outcomes net of 14 bps "
            "and funding, entry at the open of the hour after the decision. Quintiles are "
            "of the whole history; neighbouring outcomes overlap; with ~40 features some "
            "quintile looks good by chance. feature_mean_long = always long over the "
            "decisions that have the feature. lev_*_p10 = the highest isolated leverage 90 % "
            "of those positions survived (1 % maintenance). risk: per horizon the "
            "forecast sigma of the hold's log return (sigma_event with FOMC / CPI inside "
            "it) and lev_<side>_p90/95/99 = the leverage that survives that share of "
            "positions (mart_btc_risk, checked out of sample)."
        ),
        "daily": jsonable(marts.btc_latest(con, "1d")),
        "intraday": jsonable(marts.btc_latest(con, "3h")),
        "cadence": cadence,
        "horizon": horizon,
        "always": jsonable(marts.btc_baseline(con, cadence, horizon)),
        "situation": records(situation),
        "survival": records(marts.btc_survival(con, cadence, horizon)),
        "risk": records(marts.btc_risk(con)) if marts.has_btc_risk(snapshot) else None,
    }
