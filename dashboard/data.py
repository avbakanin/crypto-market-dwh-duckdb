"""Read the newest complete mart export and shape it for the dashboard.

The export contract (ingestion/export_marts.py): data/marts/<export_id>/<table>.parquet,
the manifest _manifest.json written last. A directory without the manifest is an export
in progress and is never read. Everything here is a plain function over a Snapshot, a
DuckDB connection or a DataFrame; the Streamlit page (app.py) only lays out the results.

The dashboard reads files, never the warehouse: DuckDB lets one process hold its file
while the pipeline writes it, and the files are the same whatever engine builds the
marts. Numbers arrive as DOUBLE: fine for display and charts, the stored facts stay
decimal in the files where the warehouse keeps them decimal.
"""

from __future__ import annotations

import json
import math
import re
import statistics
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

MANIFEST_NAME = "_manifest.json"
EXPORT_ID = re.compile(r"\d{8}T\d{6}Z")  # the UTC as-of moment, like a landing-zone batch

# Columns the queries below read, per table: checked against the manifest before loading,
# so an export with a renamed or dropped column fails with its name, not with a SQL error.
REQUIRED_COLUMNS: dict[str, frozenset[str]] = {
    "dim_symbol": frozenset({"symbol", "has_perpetual"}),
    "fct_pump_events": frozenset(
        {
            "pump_event_id",
            "symbol",
            "event_hour",
            "event_scope",
            "market_breadth",
            "episode_hours",
            "overlaps_previous_event",
            "return_1h",
            "return_4h",
            "return_before",
            "return_after",
            "volume_ratio_before",
            "volume_ratio_event",
            "volume_ratio_after",
            "open_interest_change_before",
            "open_interest_change_after",
            "funding_rate_8h_before",
        }
    ),
    "fct_pump_event_window": frozenset(
        {
            "pump_event_id",
            "offset_hours",
            "open_time",
            "return_since_start",
            "volume_ratio",
            "taker_buy_share",
            "funding_premium_8h",
            "open_interest_change_since_start",
        }
    ),
    "mart_pump_profile": frozenset(
        {
            "event_scope",
            "offset_hours",
            "metric",
            "events",
            "event_median",
            "event_p25",
            "event_p75",
            "control_hours",
            "control_median",
            "median_excess",
        }
    ),
    "dq_check_results": frozenset(
        {
            "invocation_id",
            "run_started_at",
            "dbt_command",
            "check_unique_id",
            "check_name",
            "check_type",
            "model_name",
            "severity",
            "status",
            "failures",
            "failures_relation",
            "logged_at",
            "is_latest",
        }
    ),
}
# The BTC track's tab (docs/btc_track.md): the features it reads per cadence, with a short
# label, and the outcome suffixes of each horizon. Fixed names: they go into SQL as they are.
BTC_DAILY = "mart_btc_daily"
BTC_3H = "mart_btc_3h"
BTC_TABLES = (BTC_DAILY, BTC_3H)
BTC_RISK = "mart_btc_risk"  # expected volatility and surviving leverage (optional table)
BTC_RISK_HORIZONS = {4: "4 h", 12: "12 h", 24: "24 h", 72: "3 d", 168: "7 d", 336: "14 d"}
BTC_DAILY_FEATURES: dict[str, str] = {
    "ret_1d": "return 1 d",
    "ret_7d": "return 7 d",
    "ret_30d": "return 30 d",
    "ret_90d": "return 90 d",
    "ret_365d": "return 365 d",
    "close_to_sma50": "close vs SMA 50",
    "close_to_sma200": "close vs SMA 200",
    "sma50_to_sma200": "SMA 50 vs SMA 200",
    "rv_7d": "realized vol 7 d (daily)",
    "rv_30d": "realized vol 30 d (daily)",
    "rv_7d_to_90d": "vol 7 d / 90 d",
    "drawdown_365d": "drawdown from 365 d high",
    "rise_from_low_365d": "rise from 365 d low",
    "range_pos_30d": "position in 30 d range",
    "days_since_halving": "days since halving",
    "funding_1d": "funding 1 d",
    "funding_7d": "funding 7 d",
    "funding_z_30d": "funding z 30 d",
    "oi_chg_1d": "open interest 1 d",
    "oi_chg_7d": "open interest 7 d",
    "global_ls": "accounts long/short",
    "global_ls_chg_7d": "accounts long/short 7 d",
    "top_position_ls": "top traders long/short",
    "taker_buy_share_1d": "taker buy share 1 d",
    "taker_buy_share_7d": "taker buy share 7 d",
    "turnover_z_30d": "turnover z 30 d",
    "breadth_above_sma20": "alts above SMA 20",
    "breadth_ret_7d_median": "alts median return 7 d",
    "premium_1d": "perp premium 1 d",
    "premium_7d": "perp premium 7 d",
    "spot_share_7d": "spot share of volume 7 d",
    "dvol_btc": "DVOL",
    "dvol_btc_chg_7d": "DVOL 7 d",
    "stablecoins_chg_30d": "stablecoins 30 d",
    "vix": "VIX",
    "vix_chg_7d": "VIX 7 d",
    "spx_ret_30d": "S&P 500 30 d",
    "dgs10_chg_30d": "10y yield 30 d",
}
BTC_3H_FEATURES: dict[str, str] = {
    "ret_1h": "return 1 h",
    "ret_3h": "return 3 h",
    "ret_6h": "return 6 h",
    "ret_12h": "return 12 h",
    "ret_24h": "return 24 h",
    "ret_72h": "return 72 h",
    "rv_24h": "realized vol 24 h",
    "rv_24h_to_30d": "vol 24 h / 30 d",
    "close_to_sma24h": "close vs SMA 24 h",
    "close_to_sma168h": "close vs SMA 7 d",
    "range_pos_24h": "position in 24 h range",
    "premium_1h": "perp premium 1 h",
    "premium_24h": "perp premium 24 h",
    "taker_buy_share_3h": "taker buy share 3 h",
    "taker_buy_share_24h": "taker buy share 24 h",
    "volume_ratio_3h": "volume 3 h vs 30 d",
    "oi_chg_3h": "open interest 3 h",
    "oi_chg_24h": "open interest 24 h",
    "funding_last": "last funding rate",
}
BTC_HORIZONS: dict[str, tuple[str, ...]] = {
    "1d": ("1d", "3d", "7d", "14d"),
    "3h": ("4h", "12h", "24h"),
}
BTC_LEVERAGES = (2, 3, 5, 10, 20)
BTC_MAINTENANCE = 0.01  # as the labels: isolated margin, 1 % maintenance


def btc_outcome_columns(cadence: str) -> frozenset[str]:
    return frozenset(
        f"{kind}_{side}_{h}"
        for h in BTC_HORIZONS[cadence]
        for kind in ("net", "mae")
        for side in ("long", "short")
    )


BTC_COLUMNS: dict[str, frozenset[str]] = {
    BTC_DAILY: frozenset(BTC_DAILY_FEATURES)
    | btc_outcome_columns("1d")
    | {
        "decision_date",
        "close_price",
        "close_to_sma200",
        "drawdown_365d",
        "price_source",
        "weekday",
        "month_of_year",
        "days_since_halving",
        "era",
    },
    BTC_3H: frozenset(BTC_3H_FEATURES)
    | btc_outcome_columns("3h")
    | {"decision_time", "close_price", "hour_of_day", "era"},
}
BTC_RISK_COLUMNS = frozenset(
    {"decision_time", "horizon_hours", "sigma", "sigma_event", "events_in_window"}
    | {f"lev_{side}_p{p}" for side in ("long", "short") for p in (90, 95, 99)}
)

# Exports made before a table existed lack it; the page shows what it can without it.
OPTIONAL_COLUMNS: dict[str, frozenset[str]] = {
    "dq_data_coverage": frozenset(
        {"dataset", "row_count", "symbol_count", "data_from", "data_to", "latest_batch_id"}
    ),
    # The signal system's datasets, exported since 2026-12-04.
    "dq_um_data_coverage": frozenset(
        {"dataset", "row_count", "symbol_count", "data_from", "data_to", "latest_batch_id"}
    ),
    # The forward test (signals/), exported since stage 4.
    "fct_signal_log": frozenset(
        {
            "decision_date",
            "version",
            "status",
            "reason",
            "symbol",
            "side",
            "hedge_symbol",
            "hedge_side",
            "hedge_ratio",
            "stop_loss",
            "planned_exit_time",
            "outcome_status",
            "exit_reason",
            "net_return",
            "mae",
            "excess_return",
        }
    ),  # fmt: skip
    "mart_signal_performance": frozenset(
        {
            "version",
            "days_logged",
            "days_missed",
            "trades",
            "open_trades",
            "closed_trades",
            "stopped_trades",
            "hit_rate",
            "mean_net",
            "ci_low",
            "ci_high",
            "mean_excess",
            "survive_3x_share",
            "worst_net",
            "days_running",
            "criteria_met",
        }
    ),  # fmt: skip
    # The hypothesis engine and its candidates, exported since 2026-11-29.
    "mart_hypothesis_funnel": frozenset({"step", "stage", "kind", "rules", "engine_run_id"}),
    "mart_candidate_status": frozenset(
        {
            "rule_hash",
            "rule_text",
            "side",
            "horizon_days",
            "registered_on",
            "state",
            "state_since",
            "closed_trades",
            "closed_trade_days",
            "days_running",
            "registered_p_edge",
            "post_p_edge",
            "forward_p_edge",
            "post_p_hit",
            "post_mean_net",
            "history_events",
            "history_mean_net",
            "history_hit_rate",
            "history_mean_excess",
            "entries_logged",
            "realized_mean_net",
            "realized_hit_rate",
        }
    ),  # fmt: skip
    "fct_candidate_entries": frozenset(
        {
            "decision_date",
            "rule_hash",
            "rule_text",
            "symbol",
            "side",
            "horizon_days",
            "p_edge",
            "p_hit",
            "is_closed",
            "net_return",
            "is_hit",
            "mae",
            "mfe",
        }
    ),  # fmt: skip
    "mart_candidate_calibration": frozenset(
        {
            "p_hit_bin",
            "closed_entries",
            "predicted_hit_rate",
            "realized_hit_rate",
            "ci_low",
            "ci_high",
            "is_off",
        }
    ),  # fmt: skip
    # Monitoring of the paper test and the candidates (signals/monitor.py), since 2026-12-03.
    "mart_monitor_subjects": frozenset(
        {
            "as_of",
            "labels_through",
            "stream",
            "subject",
            "subject_text",
            "closed_entries",
            "closed_days",
            "predicted_net",
            "realized_net",
            "ci_low",
            "ci_high",
            "t_stat",
            "spearman",
            "predicted_hit_rate",
            "realized_hit_rate",
            "open_entries",
            "overdue_entries",
            "missed_days",
            "last_missed",
            "alerts",
        }
    ),  # fmt: skip
    "mart_monitor_drift": frozenset(
        {
            "stream",
            "subject_text",
            "feature",
            "reference",
            "live_days",
            "reference_days",
            "out_share",
            "psi",
            "ks",
            "is_alert",
        }
    ),  # fmt: skip
    "mart_monitor_alerts": frozenset({"as_of", "alert_kind", "alert_text", "is_event"}),
    # The event calendar (docs/events.md), exported since 2026-12-05.
    "fct_market_events": frozenset(
        {
            "event_id",
            "event_type",
            "event_time_utc",
            "detail",
            "outcome_text",
            "dgs2_change_bp",
            "decision_group",
            "yield_group",
        }
    ),
    "fct_market_event_windows": frozenset(
        {
            "event_id",
            "symbol",
            "window_kind",
            "ret_pre_24h",
            "ret_1h",
            "ret_4h",
            "ret_24h",
            "ret_72h",
            "range_24h",
        }
    ),
    "fct_market_event_path": frozenset({"event_id", "symbol", "offset_hours", "ret_from_anchor"}),
    "mart_market_event_summary": frozenset(
        {
            "event_type",
            "grouping",
            "group_value",
            "symbol",
            "n_events",
            "ratio_abs_ret_4h",
            "ratio_abs_ret_24h",
            "up_share_24h",
            "ret_24h",
            "ret_24h_low",
            "ret_24h_high",
            "survive_long_10x",
            "base_survive_long_10x",
        }
    ),
    # The BTC track's tab, exported since 2026-12-05.
    **BTC_COLUMNS,
    # BTC's expected volatility and leverage, exported since 2026-12-05 (B4b).
    BTC_RISK: BTC_RISK_COLUMNS,
}
FUNNEL = "mart_hypothesis_funnel"
CANDIDATE_STATUS = "mart_candidate_status"
CANDIDATE_ENTRIES = "fct_candidate_entries"
CALIBRATION = "mart_candidate_calibration"
MONITOR_SUBJECTS = "mart_monitor_subjects"
MONITOR_DRIFT = "mart_monitor_drift"
MONITOR_ALERTS = "mart_monitor_alerts"
SIGNAL_LOG = "fct_signal_log"
EVENTS = "fct_market_events"
EVENT_WINDOWS = "fct_market_event_windows"
EVENT_PATH = "fct_market_event_path"
EVENT_SUMMARY = "mart_market_event_summary"
EVENT_TABLES = (EVENTS, EVENT_WINDOWS, EVENT_PATH, EVENT_SUMMARY)
EVENT_TYPES = ("FOMC", "CPI", "NFP", "OPEX")
EVENT_SYMBOLS = ("BTCUSDT", "ETHUSDT")
# The groupings of mart_market_event_summary per type, and the column of fct_market_events
# each splits by. Fixed names: they go into SQL as they are.
EVENT_GROUPINGS: dict[str, tuple[str, ...]] = {
    "FOMC": ("all", "yields", "decision"),
    "CPI": ("all", "yields"),
    "NFP": ("all", "yields"),
    "OPEX": ("all", "detail"),
}
GROUP_COLUMNS = {
    "all": "'all'",
    "yields": "yield_group",
    "decision": "decision_group",
    "detail": "detail",
}
SIGNAL_PERFORMANCE = "mart_signal_performance"
COVERAGE = "dq_data_coverage"
UM_COVERAGE = "dq_um_data_coverage"
DATA_AS_OF_DATASET = "klines_1h"  # prices: the dataset every mart is built on

# The pipeline exports every 3 hours; one missed run plus the watchdog's hour of grace.
STALE_AFTER = timedelta(hours=4)


class SnapshotError(Exception):
    """The newest complete export cannot be read as the dashboard expects."""


@dataclass(frozen=True)
class Snapshot:
    export_id: str
    directory: Path
    exported_at: datetime  # aware, UTC
    rows: dict[str, int]  # per table present, from the manifest

    @property
    def tables(self) -> tuple[str, ...]:
        return tuple(self.rows)


def is_export_id(name: str) -> bool:
    return EXPORT_ID.fullmatch(name) is not None


Contract = Mapping[str, frozenset[str]]  # table -> the columns a reader needs


def latest_snapshot(
    root: Path, required: Contract = REQUIRED_COLUMNS, optional: Contract = OPTIONAL_COLUMNS
) -> Snapshot | None:
    """The newest complete export under root, or None if there is none yet.

    Complete: named like an export and holding the manifest. The newest complete one is
    read even when it is broken, and a newer export this process may not read is an error
    too: SnapshotError, rather than older data that would look current. The contract is
    the dashboard's unless a reader passes its own (analysis/pump_findings.py).
    """
    if not root.is_dir():
        return None
    exports = sorted(
        (d for d in root.iterdir() if d.is_dir() and is_export_id(d.name)), reverse=True
    )
    for directory in exports:
        if has_manifest(directory):
            return read_snapshot(directory, required, optional)
    return None


def has_manifest(directory: Path) -> bool:
    """False for an export still being written. Not Path.is_file(): it would also say
    False for a directory this process may not read, and the page would quietly fall
    back to an older export."""
    try:
        (directory / MANIFEST_NAME).stat()
    except FileNotFoundError:
        return False
    except PermissionError as exc:
        raise SnapshotError(f"Export {directory.name}: no permission to read it") from exc
    return True


def read_snapshot(
    directory: Path, required: Contract = REQUIRED_COLUMNS, optional: Contract = OPTIONAL_COLUMNS
) -> Snapshot:
    """Check an export's manifest against what a reader needs: the required tables must
    be there, an optional table only when listed; each with its columns and its file."""
    name = directory.name
    try:
        manifest = json.loads((directory / MANIFEST_NAME).read_text(encoding="utf-8"))
        export_id = manifest["export_id"]
        exported_at = datetime.fromisoformat(manifest["exported_at_utc"])
        listed = manifest["tables"]
        if not isinstance(listed, dict):
            raise TypeError("tables is not a mapping")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise SnapshotError(f"Export {name}: unreadable manifest ({exc})") from exc
    if export_id != name:
        raise SnapshotError(f"Export {name}: the manifest is of export {export_id}")
    if exported_at.utcoffset() is None:
        raise SnapshotError(f"Export {name}: exported_at_utc has no time zone")

    missing = [table for table in required if table not in listed]
    if missing:
        raise SnapshotError(f"Export {name}: no table {', '.join(missing)}")
    wanted = {**required, **{t: c for t, c in optional.items() if t in listed}}
    rows: dict[str, int] = {}
    for table, columns in wanted.items():
        entry = listed[table]
        absent = sorted(columns - set(entry.get("columns", {})))
        if absent:
            raise SnapshotError(f"Export {name}: {table} has no column {', '.join(absent)}")
        if not (directory / f"{table}.parquet").is_file():
            raise SnapshotError(f"Export {name}: file {table}.parquet is missing")
        rows[table] = int(entry["rows"])
    return Snapshot(export_id, directory, exported_at.astimezone(UTC), rows)


def open_snapshot(snapshot: Snapshot) -> duckdb.DuckDBPyConnection:
    """An in-memory DuckDB holding the snapshot's tables, row counts checked.

    The files are read once, here; afterwards the connection cannot touch files at all
    (external access off, configuration locked), so every query sees this snapshot even
    if the export is pruned meanwhile. Use .cursor() per thread.
    """
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET TimeZone = 'UTC'")
        for table in snapshot.tables:  # names from a reader's contract, checked by the manifest
            path = snapshot.directory / f"{table}.parquet"
            try:
                con.read_parquet(str(path)).create(table)
            except (duckdb.IOException, duckdb.InvalidInputException) as exc:  # unreadable, damaged
                raise SnapshotError(
                    f"Export {snapshot.export_id}: cannot read {path.name} ({exc})"
                ) from exc
            loaded = scalar(con, f"SELECT count(*) FROM {table}")
            if loaded != snapshot.rows[table]:
                raise SnapshotError(
                    f"Export {snapshot.export_id}: {table} has {loaded} rows, "
                    f"the manifest {snapshot.rows[table]}"
                )
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
    except BaseException:
        con.close()
        raise
    return con


def first_row(con: duckdb.DuckDBPyConnection, sql: str, params: Any = None) -> tuple | None:
    """The first row of a result, or None. fetchall, not fetchone: DuckDB 2 keeps the
    connection busy until a result is read to the end."""
    rows = con.execute(sql, params).fetchall()
    return rows[0] if rows else None


def scalar(con: duckdb.DuckDBPyConnection, sql: str, params: Any = None) -> Any:
    row = first_row(con, sql, params)
    return None if row is None else row[0]


def frame(con: duckdb.DuckDBPyConnection, sql: str, params: Any = None) -> pd.DataFrame:
    return con.execute(sql, params).df()


# --- freshness ---------------------------------------------------------------------------


def snapshot_age(snapshot: Snapshot, now: datetime) -> timedelta:
    if now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    return now - snapshot.exported_at


def is_stale(snapshot: Snapshot, now: datetime) -> bool:
    return snapshot_age(snapshot, now) > STALE_AFTER


def coverage(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """How far each dataset reaches, and how old its last point was at the export: the
    signal system's datasets (when the export has them) first, then the first study's."""
    if COVERAGE not in snapshot.tables:
        return None
    signal_system = (
        f"SELECT 'signal system' AS scope, 1 AS part, * FROM {UM_COVERAGE} UNION ALL BY NAME "
        if UM_COVERAGE in snapshot.tables
        else ""
    )
    return frame(
        con,
        f"""
        SELECT
            scope, dataset, row_count, symbol_count, data_from, data_to, latest_batch_id,
            date_diff('minute', data_to, $exported_at) / 60.0 AS hours_behind_export
        FROM (
            {signal_system}
            SELECT 'first study' AS scope, 2 AS part, * FROM {COVERAGE}
        )
        ORDER BY part, dataset = $prices DESC, dataset
        """,
        {"exported_at": snapshot.exported_at, "prices": DATA_AS_OF_DATASET},
    )


def data_as_of(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> datetime | None:
    """End of the last closed hourly candle in the marts, or None if the export lacks it."""
    if COVERAGE not in snapshot.tables:
        return None
    value = scalar(
        con,
        "SELECT data_to FROM dq_data_coverage WHERE dataset = $dataset",
        {"dataset": DATA_AS_OF_DATASET},
    )
    return None if value is None else value.astimezone(UTC)


# --- pumps -------------------------------------------------------------------------------

SCOPES = {
    "all": "All events",
    "single_coin": "Single coin",
    "multi_coin": "Market move (2+ coins)",
}


@dataclass(frozen=True)
class PumpFilter:
    scope: str = "all"
    symbols: tuple[str, ...] = ()  # empty: every symbol
    date_from: date | None = None  # UTC dates, both ends included
    date_to: date | None = None
    min_return: float = 0.0  # fraction, on top of the marts' 5 % rule
    exclude_overlaps: bool = False

    def __post_init__(self) -> None:
        if self.scope not in SCOPES:
            raise ValueError(f"Unknown scope {self.scope!r}")


def symbol_options(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Every whitelisted symbol with its number of events (0 for a symbol without one)."""
    return frame(
        con,
        """
        SELECT s.symbol, s.has_perpetual, count(e.pump_event_id) AS events
        FROM dim_symbol AS s
        LEFT JOIN fct_pump_events AS e ON e.symbol = s.symbol
        GROUP BY s.symbol, s.has_perpetual
        ORDER BY events DESC, s.symbol
        """,
    )


def event_date_range(con: duckdb.DuckDBPyConnection) -> tuple[date, date] | None:
    row = first_row(con, "SELECT min(event_hour)::DATE, max(event_hour)::DATE FROM fct_pump_events")
    if row is None or row[0] is None:
        return None
    return row[0], row[1]


def pump_events(con: duckdb.DuckDBPyConnection, flt: PumpFilter) -> pd.DataFrame:
    """Events matching the filter, newest first."""
    return frame(
        con,
        """
        SELECT
            pump_event_id, event_hour, symbol, event_scope, market_breadth, episode_hours,
            return_1h, return_4h, return_before, return_after,
            volume_ratio_before, volume_ratio_event, volume_ratio_after,
            open_interest_change_before, open_interest_change_after,
            funding_rate_8h_before, overlaps_previous_event
        FROM fct_pump_events
        WHERE ($scope = 'all' OR event_scope = $scope)
            AND (len($symbols::VARCHAR[]) = 0 OR list_contains($symbols::VARCHAR[], symbol))
            AND ($date_from::DATE IS NULL OR event_hour::DATE >= $date_from::DATE)
            AND ($date_to::DATE IS NULL OR event_hour::DATE <= $date_to::DATE)
            AND return_1h >= $min_return
            AND NOT ($exclude_overlaps AND overlaps_previous_event)
        ORDER BY event_hour DESC, symbol
        """,
        {
            "scope": flt.scope,
            "symbols": list(flt.symbols),
            "date_from": flt.date_from,
            "date_to": flt.date_to,
            "min_return": flt.min_return,
            "exclude_overlaps": flt.exclude_overlaps,
        },
    )


def pump_summary(events: pd.DataFrame) -> dict[str, Any]:
    """Headline counts of a pump_events result. Days count separately: events of one
    hour (a market move) are not independent observations."""
    if events.empty:
        return {
            "events": 0,
            "symbols": 0,
            "days": 0,
            "single_coin": 0,
            "multi_coin": 0,
            "median_return_1h": None,
        }
    scopes: dict[str, int] = events["event_scope"].value_counts().to_dict()
    return {
        "events": len(events),
        "symbols": events["symbol"].nunique(),
        "days": events["event_hour"].dt.date.nunique(),
        "single_coin": scopes.get("single_coin", 0),
        "multi_coin": scopes.get("multi_coin", 0),
        "median_return_1h": statistics.median(events["return_1h"].tolist()),
    }


PERCENT_COLUMNS = (
    "return_1h",
    "return_4h",
    "return_before",
    "return_after",
    "open_interest_change_before",
    "open_interest_change_after",
)
BASIS_POINT_COLUMNS = ("funding_rate_8h_before",)


def events_table(events: pd.DataFrame) -> pd.DataFrame:
    """pump_events for display: fractions in percent, funding in basis points, and the
    scope under the label the filter uses."""
    table = events.copy()
    table["scope_label"] = table["event_scope"].map(SCOPES.__getitem__)
    table[list(PERCENT_COLUMNS)] = table[list(PERCENT_COLUMNS)] * 100
    table[list(BASIS_POINT_COLUMNS)] = table[list(BASIS_POINT_COLUMNS)] * 10_000
    return table


def event_window(con: duckdb.DuckDBPyConnection, pump_event_id: str) -> pd.DataFrame:
    """One event's hours, -24 ... +24 around the pump hour (offset 0)."""
    return frame(
        con,
        """
        SELECT
            offset_hours, open_time, return_since_start, volume_ratio, taker_buy_share,
            funding_premium_8h, open_interest_change_since_start
        FROM fct_pump_event_window
        WHERE pump_event_id = $id
        ORDER BY offset_hours
        """,
        {"id": pump_event_id},
    )


# --- profile -----------------------------------------------------------------------------


@dataclass(frozen=True)
class Metric:
    label: str
    unit: str  # "%" (a fraction shown in percent), "x" (a ratio), "bp" (basis points)
    description: str

    @property
    def scale(self) -> float:
        return {"%": 100.0, "x": 1.0, "bp": 10_000.0}[self.unit]


METRICS: dict[str, Metric] = {
    "return_since_start": Metric(
        "Price vs start", "%", "Close against the close of hour -1, the start of the event."
    ),
    "return_since_anchor_close": Metric(
        "Price after the pump hour",
        "%",
        "Close against the close of hour 0: what buying at the end of the pump hour saw.",
    ),
    "volume_ratio": Metric(
        "Volume vs 7-day baseline", "x", "Quote volume of the hour over the 7 days before."
    ),
    "taker_buy_share": Metric(
        "Taker buy share", "%", "Share of the hour's volume bought by takers (about 50 %)."
    ),
    "funding_premium_8h": Metric(
        "Funding premium",
        "bp",
        "Funding per 8 h minus the contract's interest rate; below zero shorts pay longs.",
    ),
    "open_interest_change_since_start": Metric(
        "Open interest vs start", "%", "Open interest in coins against hour -1 (~30 days)."
    ),
    "top_position_ratio_change_since_start": Metric(
        "Top traders' long/short (positions) vs start",
        "%",
        "Long/short ratio of the top traders' positions against hour -1 (~30 days).",
    ),
    "top_account_ratio_change_since_start": Metric(
        "Top traders' long/short (accounts) vs start",
        "%",
        "Long/short ratio of the top traders' accounts against hour -1 (~30 days).",
    ),
    "global_account_ratio_change_since_start": Metric(
        "All accounts' long/short vs start",
        "%",
        "Long/short ratio of all accounts against hour -1 (~30 days).",
    ),
}


def metric_info(metric: str) -> Metric:
    """A metric the dashboard does not know yet is shown as it is, not hidden."""
    return METRICS.get(metric, Metric(metric, "x", "No description yet."))


def ordered(found: list[str], known: list[str]) -> list[str]:
    """Known values in their order, then any others alphabetically."""
    return [k for k in known if k in found] + sorted(set(found) - set(known))


def profile_options(con: duckdb.DuckDBPyConnection) -> tuple[list[str], list[str]]:
    scopes = [
        r[0] for r in con.execute("SELECT DISTINCT event_scope FROM mart_pump_profile").fetchall()
    ]
    metrics = [
        r[0] for r in con.execute("SELECT DISTINCT metric FROM mart_pump_profile").fetchall()
    ]
    return ordered(scopes, list(SCOPES)), ordered(metrics, list(METRICS))


def pump_profile(con: duckdb.DuckDBPyConnection, scope: str, metric: str) -> pd.DataFrame:
    """Event median and quartiles against the control median, by hour offset."""
    return frame(
        con,
        """
        SELECT
            offset_hours, events, event_median, event_p25, event_p75,
            control_hours, control_median, median_excess
        FROM mart_pump_profile
        WHERE event_scope = $scope AND metric = $metric
        ORDER BY offset_hours
        """,
        {"scope": scope, "metric": metric},
    )


PROFILE_VALUES = ("event_median", "event_p25", "event_p75", "control_median", "median_excess")


def scaled_profile(profile: pd.DataFrame, metric: str) -> pd.DataFrame:
    """pump_profile in the metric's display unit (percent, basis points or as is)."""
    table = profile.copy()
    table[list(PROFILE_VALUES)] = table[list(PROFILE_VALUES)] * metric_info(metric).scale
    return table


HIGHLIGHT_OFFSETS = (-6, -3, -1, 0, 1, 4, 24)


def profile_highlights(
    profile: pd.DataFrame, offsets: tuple[int, ...] = HIGHLIGHT_OFFSETS
) -> pd.DataFrame:
    """The profile at a few telling offsets: the run-up, the pump hour, the aftermath."""
    return profile.loc[profile["offset_hours"].isin(offsets)].reset_index(drop=True)


# --- data quality ------------------------------------------------------------------------

STATUS_ORDER = ("error", "fail", "warn", "skipped", "pass")

# A full build checked at least this share of the most checks any build had run so far.
# Selective runs (mutation tests, one model) are builds too, with a handful of checks;
# their numbers must not read as the pipeline's. Needs no command text, so it holds for
# any engine; the share leaves room for checks added to the project over time.
FULL_BUILD_SHARE = 0.5
FULL_BUILDS = """
    builds AS (
        SELECT invocation_id, run_started_at, count(*) AS checks
        FROM dq_check_results
        WHERE dbt_command = 'build'
        GROUP BY invocation_id, run_started_at
    ),
    full_builds AS (
        SELECT invocation_id, run_started_at
        FROM builds
        QUALIFY checks >= $full_share * max(checks) OVER (
            ORDER BY run_started_at, invocation_id ROWS UNBOUNDED PRECEDING
        )
    ),
    latest_full_build AS (
        SELECT invocation_id, run_started_at
        FROM full_builds
        ORDER BY run_started_at DESC, invocation_id DESC
        LIMIT 1
    )
"""


def latest_build(con: duckdb.DuckDBPyConnection) -> dict[str, Any] | None:
    """Status counts of the newest full dbt build's checks (data and unit tests)."""
    row = first_row(
        con,
        f"""
        WITH {FULL_BUILDS}
        SELECT
            latest_full_build.run_started_at,
            count(*),
            count_if(status = 'pass'),
            count_if(status = 'warn'),
            count_if(status IN ('fail', 'error')),
            count_if(status = 'skipped')
        FROM dq_check_results
        INNER JOIN latest_full_build USING (invocation_id)
        GROUP BY latest_full_build.run_started_at
        """,
        {"full_share": FULL_BUILD_SHARE},
    )
    if row is None:
        return None
    keys = ("run_started_at", "checks", "passed", "warned", "failed", "skipped")
    return dict(zip(keys, row, strict=True))


CHECK_LABEL = """
    CASE
        WHEN severity = 'warn' AND failures_relation IS NOT NULL
            THEN trim(split_part(failures_relation, '.', -1), '"')
        ELSE check_name
    END
"""  # warn tests store findings under a readable alias (dq_volume_anomaly); DuckDB
# quotes the parts of the relation ("crypto_dwh"."dq"."dq_volume_anomaly"), Snowflake did not


def check_status(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """The latest result of every check (is_latest of the DQ view), problems first.

    The export runs right after a full build and its dbt test, so these are that build's
    results. in_latest_build is false for a check the newest full build did not run: the
    DQ log reconciliation (dbt test), or a check no longer in the project.
    """
    return frame(
        con,
        f"""
        WITH {FULL_BUILDS}
        SELECT
            {CHECK_LABEL} AS check_label,
            check_type, model_name, severity, status, failures, failures_relation,
            logged_at,
            invocation_id IN (SELECT invocation_id FROM latest_full_build) AS in_latest_build
        FROM dq_check_results
        WHERE is_latest
        ORDER BY
            list_position($order, status) NULLS LAST,
            severity = 'warn' DESC,
            failures DESC NULLS LAST,
            check_label
        """,
        {"order": list(STATUS_ORDER), "full_share": FULL_BUILD_SHARE},
    )


def warn_history(con: duckdb.DuckDBPyConnection, only_with_findings: bool = True) -> pd.DataFrame:
    """Findings of each warn check per full dbt build over time.

    Full builds only: a dbt test run repeats a build's numbers, and a selective run
    (a mutation test) would draw a spike the pipeline never saw.
    """
    return frame(
        con,
        f"""
        WITH {FULL_BUILDS},
        history AS (
            SELECT
                run_started_at, {CHECK_LABEL} AS check_label, status, failures
            FROM dq_check_results
            WHERE severity = 'warn' AND check_type <> 'unit' AND status IN ('pass', 'warn')
                AND invocation_id IN (SELECT invocation_id FROM full_builds)
        )
        SELECT run_started_at, check_label, status, failures
        FROM history
        WHERE NOT $only OR check_label IN (
            SELECT check_label FROM history GROUP BY check_label HAVING max(failures) > 0
        )
        ORDER BY check_label, run_started_at
        """,
        {"only": only_with_findings, "full_share": FULL_BUILD_SHARE},
    )


# --- forward test ------------------------------------------------------------------------


def signal_performance(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """Results per forward version; None for an export made before the forward test."""
    if SIGNAL_PERFORMANCE not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT version, days_running, days_logged, days_missed, trades, open_trades,
               closed_trades, stopped_trades, hit_rate, mean_net, ci_low, ci_high,
               mean_excess, survive_3x_share, worst_net, criteria_met
        FROM {SIGNAL_PERFORMANCE} ORDER BY version
        """,
    )


def signal_log(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """Every logged decision, newest first; None for an export made before the forward test."""
    if SIGNAL_LOG not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT decision_date, version, status, coalesce(reason, '') AS reason, symbol, side,
               hedge_symbol, hedge_side, hedge_ratio::DOUBLE AS hedge_ratio,
               stop_loss::DOUBLE AS stop_loss, planned_exit_time, outcome_status, exit_reason,
               net_return::DOUBLE AS net_return, mae::DOUBLE AS mae,
               excess_return::DOUBLE AS excess_return
        FROM {SIGNAL_LOG} ORDER BY decision_date DESC, version
        """,
    )


# --- hypothesis engine -------------------------------------------------------------------


def hypothesis_funnel(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """Rules per gate of the latest engine run, then the candidates by state."""
    if FUNNEL not in snapshot.tables:
        return None
    return frame(con, f"SELECT step, stage, kind, rules FROM {FUNNEL} ORDER BY step")


def candidate_status(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """Candidate rules with their paper record."""
    if CANDIDATE_STATUS not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT rule_text, state, state_since, registered_on, days_running, entries_logged,
               closed_trades, closed_trade_days, post_p_edge, forward_p_edge, post_p_hit,
               post_mean_net,
               realized_mean_net,
               realized_hit_rate, history_events, history_mean_net, history_hit_rate,
               history_mean_excess
        FROM {CANDIDATE_STATUS} ORDER BY registered_on, rule_text
        """,
    )


def candidate_entries(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """Logged entries of the candidates, newest first."""
    if CANDIDATE_ENTRIES not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT decision_date, rule_text, symbol, side, horizon_days, p_edge, p_hit, is_closed,
               net_return, mae, mfe
        FROM {CANDIDATE_ENTRIES} ORDER BY decision_date DESC, rule_text, symbol
        """,
    )


def candidate_calibration(
    con: duckdb.DuckDBPyConnection, snapshot: Snapshot
) -> pd.DataFrame | None:
    """Quoted hit probability against the realized share of gains, per bin."""
    if CALIBRATION not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT p_hit_bin, closed_entries, predicted_hit_rate, realized_hit_rate, ci_low,
               ci_high, is_off
        FROM {CALIBRATION} ORDER BY p_hit_bin
        """,
    )


def monitor_subjects(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """The monitor's versions and rules: predicted against realized net, lag, missed days."""
    if MONITOR_SUBJECTS not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT stream, subject_text AS subject, closed_entries, closed_days, predicted_net,
               realized_net, ci_low, ci_high, t_stat, spearman, predicted_hit_rate,
               realized_hit_rate, open_entries, overdue_entries, missed_days, last_missed,
               alerts, as_of, labels_through
        FROM {MONITOR_SUBJECTS} ORDER BY stream DESC, subject_text
        """,
    )


def monitor_drift(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """Drift rows, those in alert and the most drifted first."""
    if MONITOR_DRIFT not in snapshot.tables:
        return None
    return frame(
        con,
        f"""
        SELECT stream, subject_text AS subject, feature, reference, live_days, reference_days,
               out_share, psi, ks, is_alert
        FROM {MONITOR_DRIFT}
        ORDER BY is_alert DESC, out_share DESC NULLS LAST, ks DESC NULLS LAST, subject, feature
        """,
    )


def monitor_alerts(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> pd.DataFrame | None:
    """The alerts in force on the monitor's last morning run."""
    if MONITOR_ALERTS not in snapshot.tables:
        return None
    return frame(
        con,
        f"SELECT as_of, alert_kind, alert_text, is_event FROM {MONITOR_ALERTS} "
        "ORDER BY alert_kind, alert_text",
    )


# --- events --------------------------------------------------------------------------------


def has_events(snapshot: Snapshot) -> bool:
    return all(table in snapshot.tables for table in EVENT_TABLES)


def upcoming_events(con: duckdb.DuckDBPyConnection, now: datetime, days: int = 45) -> pd.DataFrame:
    """Events from now on, `days` ahead."""
    return frame(
        con,
        f"""
        SELECT event_time_utc, event_type, detail FROM {EVENTS}
        WHERE event_time_utc >= ? AND event_time_utc < ? ORDER BY event_time_utc
        """,
        [now, now + timedelta(days=days)],
    )


def event_summary(con: duckdb.DuckDBPyConnection, event_type: str, symbol: str) -> pd.DataFrame:
    """The summary rows of a type and symbol: all first, then each grouping's groups."""
    return frame(
        con,
        f"""
        SELECT * EXCLUDE (event_type, symbol) FROM {EVENT_SUMMARY}
        WHERE event_type = ? AND symbol = ?
        ORDER BY grouping <> 'all', grouping, group_value
        """,
        [event_type, symbol],
    )


def event_history(
    con: duckdb.DuckDBPyConnection, event_type: str, symbol: str, now: datetime
) -> pd.DataFrame:
    """Past events of a type, newest first, with the outcome and the symbol's reaction."""
    return frame(
        con,
        f"""
        SELECT e.event_time_utc, e.detail, e.outcome_text, e.dgs2_change_bp, w.ret_pre_24h,
               w.ret_1h, w.ret_4h, w.ret_24h, w.ret_72h, w.range_24h
        FROM {EVENTS} AS e
        LEFT JOIN {EVENT_WINDOWS} AS w
            ON w.event_id = e.event_id AND w.symbol = ? AND w.window_kind = 'event'
        WHERE e.event_type = ? AND e.event_time_utc < ?
        ORDER BY e.event_time_utc DESC
        """,
        [symbol, event_type, now],
    )


def event_path(
    con: duckdb.DuckDBPyConnection, event_type: str, symbol: str, grouping: str
) -> pd.DataFrame:
    """Median path from the anchor per group and hour offset, with the events behind it."""
    column = GROUP_COLUMNS[grouping]  # KeyError for an unknown grouping: never into SQL
    return frame(
        con,
        f"""
        SELECT {column} AS group_value, p.offset_hours,
               median(p.ret_from_anchor) AS median_ret, count(*) AS events
        FROM {EVENT_PATH} AS p
        INNER JOIN {EVENTS} AS e ON e.event_id = p.event_id
        WHERE e.event_type = ? AND p.symbol = ? AND {column} IS NOT NULL
        GROUP BY ALL ORDER BY group_value, p.offset_hours
        """,
        [event_type, symbol],
    )


# --- BTC track (docs/btc_track.md) ----------------------------------------------------------


def has_btc(snapshot: Snapshot) -> bool:
    return all(table in snapshot.tables for table in BTC_TABLES)


def has_btc_risk(snapshot: Snapshot) -> bool:
    return BTC_RISK in snapshot.tables


def btc_risk(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """The newest decision's expected volatility (sigma, and sigma_event with the FOMC / CPI
    releases inside the hold) and the leverage a long or short survived with probability
    90 / 95 / 99 %, one row per horizon (mart_btc_risk, docs/btc_track.md)."""
    return frame(
        con,
        f"SELECT * FROM {BTC_RISK} WHERE decision_time = "
        f"(SELECT max(decision_time) FROM {BTC_RISK}) ORDER BY horizon_hours",
    )


def leverage_text(lev: float | None) -> str:
    """A surviving leverage, rounded down (a safe side): '<1x' when none survives."""
    if lev is None or pd.isna(lev):
        return "-"
    if lev < 1:
        return "<1x"
    return f"{math.floor(lev)}x" if lev >= 10 else f"{math.floor(lev * 10) / 10:.1f}x"


def btc_source(cadence: str) -> tuple[str, str, dict[str, str]]:
    """Table, time key and features of a cadence; KeyError for an unknown one."""
    return {
        "1d": (BTC_DAILY, "decision_date", BTC_DAILY_FEATURES),
        "3h": (BTC_3H, "decision_time", BTC_3H_FEATURES),
    }[cadence]


def btc_horizon(cadence: str, horizon: str) -> str:
    if horizon not in BTC_HORIZONS[cadence]:  # never into SQL unchecked
        raise ValueError(f"Unknown horizon {horizon!r} for cadence {cadence!r}")
    return horizon


def btc_latest(con: duckdb.DuckDBPyConnection, cadence: str) -> dict[str, Any] | None:
    """The newest decision row of a cadence, missing values as None."""
    table, key, _ = btc_source(cadence)
    rows = frame(con, f"SELECT * FROM {table} ORDER BY {key} DESC LIMIT 1")
    if rows.empty:
        return None
    return {k: None if pd.isna(v) else v for k, v in rows.iloc[0].to_dict().items()}


def max_leverage(mae: float | None) -> float | None:
    """The highest isolated leverage an excursion of `mae` (<= 0) did not liquidate."""
    if mae is None or pd.isna(mae):
        return None
    return 1 / (BTC_MAINTENANCE - mae)


def btc_baseline(con: duckdb.DuckDBPyConnection, cadence: str, horizon: str) -> dict[str, Any]:
    """Every labelled decision of a cadence: the outcome of always going long or short."""
    table, _, _ = btc_source(cadence)
    h = btc_horizon(cadence, horizon)
    row = frame(
        con,
        f"""
        SELECT count(net_long_{h}) AS n, avg(net_long_{h}) AS mean_long,
               avg((net_long_{h} > 0)::int) AS hit_long, avg(net_short_{h}) AS mean_short,
               quantile_cont(mae_long_{h}, 0.1) AS mae_long_p10,
               quantile_cont(mae_short_{h}, 0.1) AS mae_short_p10
        FROM {table} WHERE net_long_{h} IS NOT NULL
        """,
    ).iloc[0]
    return row.to_dict()


def btc_situation(con: duckdb.DuckDBPyConnection, cadence: str, horizon: str) -> pd.DataFrame:
    """Per feature: its value now, its percentile in the whole history, and what followed
    the decisions in the same quintile of it (n, mean net return long and short, the share
    of winning longs, the 10th percentile of MAE), and the mean long of every decision that
    has the feature (the perpetual's features start in 2020: their own baseline).
    Descriptive: the quintiles are of the whole history, and the outcomes of neighbouring
    decisions overlap."""
    table, key, features = btc_source(cadence)
    h = btc_horizon(cadence, horizon)
    rows = []
    for feature, label in features.items():
        found = frame(
            con,
            f"""
            WITH hist AS (
                SELECT {feature}::double AS v, net_long_{h} AS nl, net_short_{h} AS ns,
                       mae_long_{h} AS ml, mae_short_{h} AS ms
                FROM {table} WHERE {feature} IS NOT NULL
            ),
            edges AS (SELECT quantile_cont(v, [0.2, 0.4, 0.6, 0.8]) AS q FROM hist),
            tagged AS (
                SELECT hist.*, (v > q[1])::int + (v > q[2])::int + (v > q[3])::int
                       + (v > q[4])::int AS bucket
                FROM hist, edges
            ),
            now AS (
                SELECT {feature}::double AS v FROM {table} ORDER BY {key} DESC LIMIT 1
            ),
            cur AS (
                SELECT now.v, (now.v > q[1])::int + (now.v > q[2])::int + (now.v > q[3])::int
                       + (now.v > q[4])::int AS bucket,
                       (SELECT avg((hist.v <= now.v)::int) FROM hist) AS percentile
                FROM now, edges WHERE now.v IS NOT NULL
            )
            SELECT cur.v AS now, cur.percentile, cur.bucket + 1 AS quintile,
                   min(t.v) AS bucket_low, max(t.v) AS bucket_high, count(t.nl) AS n,
                   avg(t.nl) AS mean_long, avg((t.nl > 0)::int) AS hit_long,
                   avg(t.ns) AS mean_short, quantile_cont(t.ml, 0.1) AS mae_long_p10,
                   quantile_cont(t.ms, 0.1) AS mae_short_p10,
                   (SELECT avg(nl) FROM hist) AS feature_mean_long
            FROM cur LEFT JOIN tagged AS t ON t.bucket = cur.bucket AND t.nl IS NOT NULL
            GROUP BY cur.v, cur.percentile, cur.bucket
            """,
        )
        if not found.empty:
            rows.append({"feature": feature, "label": label} | found.iloc[0].to_dict())
    result = pd.DataFrame(rows)
    if not result.empty:
        result["lev_long_p10"] = result["mae_long_p10"].map(max_leverage)
        result["lev_short_p10"] = result["mae_short_p10"].map(max_leverage)
    return result


def btc_survival(con: duckdb.DuckDBPyConnection, cadence: str, horizon: str) -> pd.DataFrame:
    """Per leverage: the share of decisions whose MAE did not liquidate a long / a short
    (isolated margin, 1 % maintenance), over all history and the perpetual era alone."""
    table, _, _ = btc_source(cadence)
    h = btc_horizon(cadence, horizon)
    parts = [
        f"""
        SELECT {x} AS leverage,
               avg((mae_long_{h} > {BTC_MAINTENANCE - 1 / x})::int) AS long_all,
               avg((mae_short_{h} > {BTC_MAINTENANCE - 1 / x})::int) AS short_all,
               avg((mae_long_{h} > {BTC_MAINTENANCE - 1 / x})::int)
                   FILTER (WHERE era = 'perp') AS long_perp,
               avg((mae_short_{h} > {BTC_MAINTENANCE - 1 / x})::int)
                   FILTER (WHERE era = 'perp') AS short_perp
        FROM {table} WHERE mae_long_{h} IS NOT NULL
        """
        for x in BTC_LEVERAGES
    ]
    return frame(con, " UNION ALL ".join(parts) + " ORDER BY leverage")


# Seasonality views: the table, the grouping expression and the outcome column, fixed.
BTC_SEASONS: dict[str, tuple[str, str, str]] = {
    "hour (UTC) of the decision, next 4 h": (BTC_3H, "hour_of_day", "net_long_4h"),
    "weekday of the decision, next day": (BTC_DAILY, "weekday", "net_long_1d"),
    "month, next day": (BTC_DAILY, "month_of_year", "net_long_1d"),
    "year of the halving cycle, next day": (
        BTC_DAILY,
        "least(days_since_halving // 365, 3) + 1",
        "net_long_1d",
    ),
}


def btc_seasonality(con: duckdb.DuckDBPyConnection, view: str) -> pd.DataFrame:
    """Mean net long outcome per group with its standard error (outcomes taken as
    independent: true for the daily views, about so for 4 h every 3 h)."""
    table, group, outcome = BTC_SEASONS[view]
    return frame(
        con,
        f"""
        SELECT {group} AS grp, count({outcome}) AS n, avg({outcome}) AS mean_long,
               stddev_samp({outcome}) / sqrt(count({outcome})) AS std_error,
               avg(({outcome} > 0)::int) AS hit_long
        FROM {table} WHERE {outcome} IS NOT NULL GROUP BY grp ORDER BY grp
        """,
    )


def btc_price_history(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Daily closes (the feature day's), the SMA 200 and the source of the price."""
    return frame(
        con,
        f"""
        SELECT decision_date - 1 AS trade_date, close_price,
               close_price / (1 + close_to_sma200) AS sma200, drawdown_365d, price_source
        FROM {BTC_DAILY} ORDER BY decision_date
        """,
    )
