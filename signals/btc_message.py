"""The BTC message after every DAG run (docs/btc_track.md, B5): BTC's state at the newest
3-hourly decision, its expected volatility and the leverage that survives, the most similar
days of the past and what followed them, crashes of the past when BTC is falling hard now,
and which BTC rules fire. CONTEXT, not a signal: no BTC rule has passed its gates.

Run from repo root after dbt (the DAG's btc_message task):
    python -m signals.btc_message [--no-telegram] [--nothing-new-exit-code N]

One message per decision time T: data/signals/btc/<T>.txt is written after sending, and a T
with its file is not sent again (nothing new). The first message of a UTC day is the full
one; later ones that day leave out the similar days, the crashes and the leverage check,
and shorten the rules line to "Rules: none fires.".
The past it compares with ends before the holdout (research.config.HOLDOUT_START): decisions
whose 30 days of outcomes end before it, so the holdout stays unread.

Every sent decision is also appended to data/signals/btc/journal.jsonl (each line carries
the sha256 of the line before it): the state, the expected moves and leverage, BTCUSDT's
liquidations and the btc_v3 rules that fire, as they were at T. It is the forward record
that btc_v3 (research/btc_v3.py) is judged on and the leverage check counts: whether the
leverage of the 95 / 99 % lines survived the holds that have closed since.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd

from dashboard import data as marts
from research import btc_v3
from research.config import HOLDOUT_START
from signals import btc

PROJECT_ROOT = Path(__file__).resolve().parents[1]
WAREHOUSE = PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
OUT_DIR = PROJECT_ROOT / "data" / "signals" / "btc"
ENGINE_DIR = PROJECT_ROOT / "data" / "research" / "btc_engine"
JOURNAL_NAME = "journal.jsonl"
LIQUIDATIONS = "staging.stg_binance__um_liquidations"
LEVERAGE_CHECK_MIN = 20  # closed holds before the leverage check is shown
HOUR_FIELDS = ("close_price", "ret_3h", "ret_24h", "funding_last") + (
    "oi_chg_24h",
    "oi_coins_chg_24h",
    "premium_24h",
)
DAY_LABEL = "close D-1"
DAY_FIELDS = ("ret_7d", "ret_14d", "ret_30d", "close_to_sma200", "drawdown_365d", "rv_30d", "mvrv")
RISK_FIELDS = ("horizon_hours", "sigma", "sigma_event", "events_in_window") + tuple(
    f"lev_{side}_p{p}" for side in ("long", "short") for p in (95, 99)
)
POOL_END = HOLDOUT_START - timedelta(days=31)  # 30 days of outcomes end before the holdout
# The state a day is compared by (daily features, all from 2016).
ANALOG_FEATURES = ("ret_30d", "close_to_sma200", "drawdown_365d", "rv_30d", "mvrv")
ANALOG_SHOWN, ANALOG_POOL, ANALOG_GAP_DAYS = 5, 10, 14
CRASH_RET_14D = -0.25  # a crash: 14 days down 25 % or more (first day of a cluster)
CRASH_COOLDOWN_DAYS = 45
CRASH_NOW_RET_14D = -0.15  # the crash table is shown when BTC is down 15 % in 14 days
NO_RULES = (
    "Rules: none fires - no BTC rule passed its gates (btc_v1: 0 of 3 360; btc_v2: 0 of 26 "
    "had the power to be tested)."
)
NO_RULES_SHORT = "Rules: none fires."  # later messages of the day: the gates run daily


def pct(value: Any, signed: bool = True) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{value:+.1%}" if signed else f"{value:.1%}"


def latest(con: duckdb.DuckDBPyConnection) -> tuple[dict[str, Any], dict[str, Any]] | None:
    """The newest 3-hourly row and the daily row of its day, or None."""
    hour = marts.btc_latest(con, "3h")
    if hour is None:
        return None
    day = marts.frame(
        con,
        f"SELECT * FROM {marts.BTC_DAILY} WHERE decision_date = ?",
        [pd.Timestamp(hour["decision_date"]).date()],
    )
    if day.empty:
        return None
    row = {k: None if pd.isna(v) else v for k, v in day.iloc[0].to_dict().items()}
    return hour, row


def state_lines(hour: dict[str, Any], day: dict[str, Any]) -> list[str]:
    # Price, 3 h, 24 h, funding, OI and premium are of the hour; the rest is of the last daily
    # close and stands still all day, so it is labelled: next to a live price it would read
    # as the move up to now.
    lines = [
        f"{hour['close_price']:,.0f} · 3 h {pct(hour['ret_3h'])} · 24 h {pct(hour['ret_24h'])} "
        f"· 7 d {pct(day['ret_7d'])} · 30 d {pct(day['ret_30d'])} ({DAY_LABEL})",
        f"vs SMA 200 {pct(day['close_to_sma200'])} · from 365 d high "
        f"{pct(day['drawdown_365d'])} · vol 30 d "
        + ("-" if day["rv_30d"] is None else f"{day['rv_30d'] * 365**0.5:.0%} a year")
        + f" ({DAY_LABEL})",
    ]
    extra = []
    if day.get("mvrv") is not None and not pd.isna(day["mvrv"]):
        extra.append(
            f"MVRV {day['mvrv']:.2f} (day D-2, realized price {day['realized_price_usd']:,.0f})"
        )
    else:
        extra.append("MVRV - (CoinMetrics of D-2 not in yet)")
    if hour.get("funding_last") is not None:
        extra.append(f"funding {hour['funding_last']:+.4%}")
    if hour.get("oi_chg_24h") is not None:
        # Both: the USDT value falls with the price and hides positions opened on the way.
        coins = hour.get("oi_coins_chg_24h")
        extra.append(
            f"OI 24 h {pct(hour['oi_chg_24h'])}"
            + ("" if coins is None else f" USD / {pct(coins)} BTC")
        )
    if hour.get("premium_24h") is not None:
        extra.append(f"premium {hour['premium_24h']:+.3%}")
    if extra:
        lines.append(" · ".join(extra))
    return lines


def pool(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Daily decisions before POOL_END with the analog features, the 7- and 14-day net long
    and the 30-day price change (from the feature days' closes), oldest first."""
    columns = ", ".join(f"d.{f}" for f in ANALOG_FEATURES)
    df = marts.frame(
        con,
        f"""
        SELECT d.decision_date, d.ret_14d, {columns}, d.net_long_7d, d.net_long_14d,
               later.close_price / d.close_price - 1 AS ret_next_30d
        FROM {marts.BTC_DAILY} AS d
        LEFT JOIN {marts.BTC_DAILY} AS later
            ON later.decision_date = d.decision_date + INTERVAL 30 DAY
        WHERE d.decision_date < ?
        ORDER BY d.decision_date
        """,
        [POOL_END],
    )
    df["decision_date"] = pd.to_datetime(df["decision_date"])
    return df


def analogs(past: pd.DataFrame, now: dict[str, Any]) -> pd.DataFrame:
    """The nearest past days to `now` in z-scores of ANALOG_FEATURES (scaled over the past),
    greedily at least ANALOG_GAP_DAYS apart, up to ANALOG_POOL, nearest first."""
    if any(now.get(f) is None for f in ANALOG_FEATURES):
        return past.iloc[0:0]
    x = past[list(ANALOG_FEATURES)].to_numpy(dtype=float)
    ok = ~np.isnan(x).any(axis=1)
    std = x[ok].std(axis=0)  # a difference needs no centring
    target = np.array([float(now[f]) for f in ANALOG_FEATURES])
    distance = np.full(len(past), np.inf)
    distance[ok] = np.sqrt((((x[ok] - target) / std) ** 2).sum(axis=1))
    chosen: list[int] = []
    for i in np.argsort(distance, kind="stable"):
        if not np.isfinite(distance[i]) or len(chosen) == ANALOG_POOL:
            break
        d = past["decision_date"].iloc[i]
        if all(abs((d - past["decision_date"].iloc[j]).days) >= ANALOG_GAP_DAYS for j in chosen):
            chosen.append(int(i))
    return past.iloc[chosen].assign(distance=distance[chosen])


def analog_lines(past: pd.DataFrame, now: dict[str, Any]) -> list[str]:
    near = analogs(past, now)
    if near.empty:
        return []
    lines = [
        f"Most similar days before {HOLDOUT_START:%Y-%m} (30 d return, vs SMA 200, drawdown, "
        "vol, MVRV) and the next 7 / 14 d long, 30 d price:"
    ]
    for row in near.head(ANALOG_SHOWN).to_dict("records"):
        lines.append(
            f"  {row['decision_date']:%Y-%m-%d}: {pct(row['net_long_7d'])} / "
            f"{pct(row['net_long_14d'])}, {pct(row['ret_next_30d'])}"
        )
    long14 = near["net_long_14d"].dropna()
    base = past["net_long_14d"].dropna()
    if len(long14):
        lines.append(
            f"  {len(near)} nearest: 14 d long median {pct(long14.median())}, wins "
            f"{int(np.count_nonzero(long14.to_numpy() > 0))} of {len(long14)}; every day "
            f"{pct(base.median())}"
        )
    return lines


def crashes(past: pd.DataFrame) -> pd.DataFrame:
    """First days of 14-day falls of CRASH_RET_14D or worse, CRASH_COOLDOWN_DAYS apart."""
    rows, last = [], None
    for row in past.to_dict("records"):
        r = row["ret_14d"]
        if r is not None and not pd.isna(r) and r <= CRASH_RET_14D:
            if last is None or (row["decision_date"] - last).days > CRASH_COOLDOWN_DAYS:
                rows.append(row)
                last = row["decision_date"]
    return pd.DataFrame(rows, columns=past.columns)


def crash_lines(past: pd.DataFrame, day: dict[str, Any]) -> list[str]:
    ret14 = day.get("ret_14d")
    if ret14 is None or ret14 > CRASH_NOW_RET_14D:
        return []
    table = crashes(past)
    lines = [
        f"BTC is {pct(ret14)} in 14 d. Crashes before {HOLDOUT_START:%Y-%m} (14 d <= "
        f"{CRASH_RET_14D:.0%}) and the next 14 d long, 30 d price:"
    ]
    for row in table.to_dict("records"):
        lines.append(
            f"  {row['decision_date']:%Y-%m-%d} {pct(row['ret_14d'])}: "
            f"{pct(row['net_long_14d'])}, {pct(row['ret_next_30d'])}"
        )
    return lines


def rules_line(engine_dir: Path = ENGINE_DIR, full: bool = True) -> str:
    """Survivors of every recorded BTC engine run; none so far (said in full in the day's
    first message only, as the gates do not change within a day)."""
    survivors = []
    for path in sorted(engine_dir.glob("*/survivors.json")):
        survivors += json.loads(path.read_text(encoding="utf-8"))
    if not survivors:
        return NO_RULES if full else NO_RULES_SHORT
    names = ", ".join(s["text"] for s in survivors)
    return f"Rules: {len(survivors)} survived the gates, not wired as candidates yet: {names}"


def plain(value: Any) -> Any:
    """A JSON value: None for missing, floats for numbers, ISO text for times."""
    if value is None:
        return None
    if isinstance(value, datetime | pd.Timestamp):
        return pd.Timestamp(value).isoformat()
    if isinstance(value, str | bool):
        return value
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    return None if np.isnan(number) else number


def table_exists(con: duckdb.DuckDBPyConnection, schema: str, name: str) -> bool:
    found = con.execute(
        "select count(*) from information_schema.tables where table_schema = ? and table_name = ?",
        [schema, name],
    ).fetchone()
    return bool(found and found[0])


def liquidations(con: duckdb.DuckDBPyConnection, moment: datetime) -> dict[str, Any]:
    """btc_v3's inputs at T from BTCUSDT's forced orders before T."""
    schema, name = LIQUIDATIONS.split(".")
    if not table_exists(con, schema, name):
        return btc_v3.liquidation_state(pd.DataFrame(), moment, None, None)
    bounds = con.execute(f"select min(trade_time), max(trade_time) from {LIQUIDATIONS}").fetchone()
    first, last = (None, None) if bounds is None else bounds
    events = con.execute(
        f"select trade_time, liquidated_side, notional_usdt::double as notional_usdt "
        f"from {LIQUIDATIONS} where contract_symbol = 'BTCUSDT' and trade_time >= ? "
        "and trade_time < ?",
        [moment - btc_v3.BASELINE, moment],
    ).df()

    def aware(value: Any) -> datetime | None:
        if value is None or pd.isna(value):
            return None
        return datetime.fromisoformat(pd.Timestamp(value).isoformat()).astimezone(UTC)

    last_before = aware(last)
    if last_before is not None and last_before >= moment:
        last_before = moment  # data past T: the window before T is complete
    return btc_v3.liquidation_state(events, moment, aware(first), last_before)


def read_journal(out_dir: Path) -> list[dict]:
    path = out_dir / JOURNAL_NAME
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def append_journal(out_dir: Path, record: dict) -> None:
    """Append one line chained to the previous one by its sha256."""
    path = out_dir / JOURNAL_NAME
    lines = path.read_bytes().splitlines() if path.is_file() else []
    prev = hashlib.sha256(lines[-1]).hexdigest() if lines else None
    body = json.dumps({**record, "prev_sha256": prev}, sort_keys=True, allow_nan=False)
    out_dir.mkdir(parents=True, exist_ok=True)
    with path.open("ab") as out:
        out.write(body.encode() + b"\n")


def labels(con: duckdb.DuckDBPyConnection, since: datetime) -> pd.DataFrame:
    """BTC labels of decisions from `since` (empty without the table)."""
    if not table_exists(con, "marts", "fct_btc_forward_returns"):
        return pd.DataFrame()
    df = con.execute(
        "select cadence, decision_time, horizon_hours, max_leverage_long, max_leverage_short, "
        "net_return_long, net_return_short from marts.fct_btc_forward_returns "
        "where decision_time >= ?",
        [since],
    ).df()
    df["decision_time"] = pd.to_datetime(df["decision_time"], utc=True)
    return df


def label_key(df: pd.DataFrame) -> dict[tuple[datetime, int], dict]:
    """(decision time, horizon hours) -> label: the 3-hour cadence for 4 / 12 / 24 hours,
    the daily one (decisions at 00:00 UTC) for 3 / 7 / 14 days."""
    out = {}
    for row in df.to_dict("records"):
        h = int(row["horizon_hours"])
        if (row["cadence"] == "3h") == (h <= 24):
            out[(row["decision_time"].to_pydatetime(), h)] = row
    return out


def leverage_check(records: list[dict], found: dict[tuple[datetime, int], dict]) -> str | None:
    """Whether the logged 95 / 99 % leverage survived the holds that closed: a hold survives
    when its leverage stays at or below the most its path allowed (max_leverage_*)."""
    tally: dict[tuple[str, int], list[bool]] = {}
    holds = 0
    for record in records:
        moment = datetime.fromisoformat(record["decision_time"])
        for risk in record.get("risk", []):
            label = found.get((moment, int(risk["horizon_hours"])))
            if label is None:
                continue
            holds += 1
            for side in ("long", "short"):
                allowed = label[f"max_leverage_{side}"]
                for p in (95, 99):
                    lev = risk.get(f"lev_{side}_p{p}")
                    if lev is None or allowed is None or pd.isna(allowed):
                        continue
                    tally.setdefault((side, p), []).append(bool(lev <= allowed))
    if holds < LEVERAGE_CHECK_MIN:
        return None
    share = {k: float(np.mean(v)) for k, v in tally.items()}

    def cell(side: str, p: int) -> str:
        return "-" if (side, p) not in share else f"{share[(side, p)]:.0%}"

    first = min(datetime.fromisoformat(r["decision_time"]) for r in records)
    return (
        f"Leverage check, forward since {first:%m-%d} ({holds} holds closed): the 95 % line "
        f"survived long {cell('long', 95)} / short {cell('short', 95)}, the 99 % line "
        f"{cell('long', 99)} / {cell('short', 99)}"
    )


def v3_line(records: list[dict], fired_now: list[str], found: dict, today: Any) -> str:
    outcomes = {}
    for (moment, h), label in found.items():
        if h == btc_v3.HORIZON_HOURS:
            outcomes[(moment, "long")] = float(label["net_return_long"])
            outcomes[(moment, "short")] = float(label["net_return_short"])
    return btc_v3.summary(btc_v3.evaluate(records, outcomes, today), fired_now)


def journal_record(
    moment: datetime, hour: dict, day: dict, risk: pd.DataFrame, liq: dict, fired: list[str]
) -> dict:
    return {
        "decision_time": moment.isoformat(),
        "logged_at": datetime.now(UTC).isoformat(),
        "decision_date": plain(day.get("decision_date")),
        **{k: plain(hour.get(k)) for k in HOUR_FIELDS},
        **{k: plain(day.get(k)) for k in DAY_FIELDS},
        "risk": [{k: plain(r.get(k)) for k in RISK_FIELDS} for r in risk.to_dict("records")],
        "liquidations": {k: plain(v) for k, v in liq.items()},
        "btc_v3": fired,
    }


def risk_frame(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    if not table_exists(con, "marts", marts.BTC_RISK):
        return pd.DataFrame()
    return marts.btc_risk(con)


def decision_time(hour: dict[str, Any]) -> datetime:
    return datetime.fromisoformat(pd.Timestamp(hour["decision_time"]).isoformat()).astimezone(UTC)


def compose(
    con: duckdb.DuckDBPyConnection,
    engine_dir: Path = ENGINE_DIR,
    full: bool = True,
    journal: list[dict] | None = None,
) -> tuple[datetime, str, dict]:
    """(decision time, text, journal record) of the newest decision; LookupError without
    one. Not full: no similar days, crashes nor leverage check (they change slowly), and the
    short rules line."""
    found = latest(con)
    if found is None:
        raise LookupError("no BTC decision with its day's features")
    hour, day = found
    moment = decision_time(hour)
    from signals import notify

    journal = journal or []
    lines = [f"₿ BTC {notify.local(moment)} - CONTEXT, not a signal", *state_lines(hour, day)]
    lines += btc.risk_lines(con, plain(hour.get("close_price")))
    liq = liquidations(con, moment)
    fired = btc_v3.fires(liq)
    since = min([datetime.fromisoformat(r["decision_time"]) for r in journal], default=moment)
    found_labels = label_key(labels(con, since)) if journal else {}
    if full:
        past = pool(con)
        lines += analog_lines(past, day)
        lines += crash_lines(past, day)
        check = leverage_check(journal, found_labels)
        if check is not None:
            lines.append(check)
    lines.append(rules_line(engine_dir, full))
    lines.append(v3_line(journal, fired, found_labels, moment.date()))
    record = journal_record(moment, hour, day, risk_frame(con), liq, fired)
    return moment, "\n".join(lines), record


def message(
    con: duckdb.DuckDBPyConnection, engine_dir: Path = ENGINE_DIR, full: bool = True
) -> tuple[datetime, str]:
    """(decision time, text) of the newest decision; see compose."""
    moment, text, _ = compose(con, engine_dir, full)
    return moment, text


def sent_today(out_dir: Path, moment: datetime) -> bool:
    """Whether a message of the UTC day of `moment` was sent already."""
    return any(out_dir.glob(f"{moment:%Y%m%d}T*Z.txt"))


def out_path(out_dir: Path, moment: datetime) -> Path:
    return out_dir / f"{moment:%Y%m%dT%H%M}Z.txt"


def utc_now() -> datetime:
    return datetime.now(UTC)


def main(argv: Sequence[str] | None = None, clock: Callable[[], datetime] = utc_now) -> int:
    parser = argparse.ArgumentParser(description="Send the BTC message of the newest decision.")
    parser.add_argument("--warehouse", type=Path, default=WAREHOUSE)
    parser.add_argument("--out-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--engine-dir", type=Path, default=ENGINE_DIR)
    parser.add_argument("--no-telegram", action="store_true")
    parser.add_argument("--nothing-new-exit-code", type=int, default=0)
    args = parser.parse_args(argv)
    from research import engine

    with engine.connect(args.warehouse) as con:
        con.execute("set search_path = 'marts'")
        hour = marts.btc_latest(con, "3h")
        if hour is None:
            print("no BTC decision")
            return args.nothing_new_exit_code
        moment = decision_time(hour)
        out = out_path(args.out_dir, moment)
        if out.exists():
            print(f"BTC message of {moment:%Y-%m-%d %H:%M} UTC is sent already")
            return args.nothing_new_exit_code
        if clock() - moment > timedelta(hours=6):
            print(f"the newest BTC decision ({moment:%Y-%m-%d %H:%M} UTC) is stale: not sent")
            return args.nothing_new_exit_code
        try:
            journal = read_journal(args.out_dir)
            full = not sent_today(args.out_dir, moment)
            moment, text, record = compose(con, args.engine_dir, full, journal)
        except LookupError as error:
            print(error)
            return args.nothing_new_exit_code
    print(text)
    if not args.no_telegram:
        from signals import notify

        notify.send(text)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    out.write_bytes((text + "\n").encode())
    append_journal(args.out_dir, record)
    return 0


if __name__ == "__main__":
    sys.exit(main())
