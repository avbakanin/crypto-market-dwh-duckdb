"""Daily market context for Telegram: extremes among the universe members. Not signals.

Run from repo root: python -m signals.screener [--no-telegram] [--nothing-new-exit-code 99]

The morning message: the CANDIDATE section first (rules of the hypothesis engine in their
paper record, signals/candidates.py: today's entries are logged here, before 01:00 UTC),
the MONITOR line (signals/monitor.py: calibration, drift, lag and missed days of the paper
test and the candidates; its alerts follow as separate messages, only when it is time to
act), the OPEN block (signals/positions.py: paper positions held, exits today and tomorrow,
stops crossed), the EVENTS block on days with a macro event or an expiry today or tomorrow
(signals/events.py), the BTC line (signals/btc.py), then the market context below: one
line per coin with the filters it meets.

Once a day, as soon as the features of today (decision date D, data of days <= D-1) are
built: the members that meet each rule, top ROWS_PER_RULE by its sort column, and a market
line. The message is saved to data/signals/screener/<D>.txt, which also marks the day as
sent (a later run exits with the nothing-new code). No rule here is a tested edge: each
condition is a pandas query that `python -m research.event_study "<query>" --side ...`
takes as it is, to see what followed it in the past.
"""

from __future__ import annotations

import argparse
import os
import sys
import traceback
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pandas as pd

from signals import crashes

PROJECT_ROOT = Path(__file__).resolve().parents[1]
WAREHOUSE = PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
OUT_DIR = PROJECT_ROOT / "data" / "signals" / "screener"
CANDIDATES_DIR = PROJECT_ROOT / "data" / "signals" / "candidates"
SIGNALS_DIR = PROJECT_ROOT / "data" / "signals"
ROWS_PER_RULE = 5


@dataclass(frozen=True)
class Rule:
    title: str
    query: str  # over int_um__features_daily plus rank_<feature> (research.data)
    sort: str
    descending: bool = True
    tag: str = ""  # its short name on a coin's line


RULES = (
    Rule("Funding hot (longs pay)", "funding_z_30d >= 3", "funding_z_30d", tag="funding hot"),
    Rule(
        "Funding cold (shorts pay)",
        "funding_z_30d <= -3",
        "funding_z_30d",
        descending=False,
        tag="funding cold",
    ),
    Rule(
        "Open interest spike", "oi_chg_1d >= 0.25 or oi_chg_7d >= 0.5", "oi_chg_7d", tag="OI spike"
    ),
    Rule(
        "Short squeeze setup (shorts pile in and pay)",
        "funding_1d < 0 and funding_z_30d <= -2 and oi_chg_7d >= 0.2",
        "oi_chg_7d",
        tag="short squeeze setup",
    ),
    Rule(
        "Long squeeze setup (longs pile in, price falls)",
        "funding_z_30d >= 2 and oi_chg_7d >= 0.2 and ret_7d <= 0",
        "oi_chg_7d",
        tag="long squeeze setup",
    ),
    Rule(
        "Top traders long, crowd short",
        "rank_top_position_ls - rank_global_ls >= 0.7",
        "rank_top_position_ls",
        tag="top long/crowd short",
    ),
    Rule(
        "Top traders short, crowd long",
        "rank_top_position_ls - rank_global_ls <= -0.7",
        "rank_top_position_ls",
        descending=False,
        tag="top short/crowd long",
    ),
)


def read_today(warehouse: Path, day: date) -> pd.DataFrame:
    """D's member features with the day's ranks (empty until the build of D)."""
    import duckdb

    from research import data

    with duckdb.connect(str(warehouse), read_only=True) as con:
        con.execute("set TimeZone = 'UTC'")
        features = con.execute(
            "select * from staging.int_um__features_daily where decision_date = ?", [day]
        ).df()
    if features.empty:
        return features
    extra = tuple(c for c in features.columns if c not in ("decision_date", "symbol"))
    return data.feature_panel(features, extra=extra)


def fmt(value: object, spec: str) -> str:
    """A feature value, or n/a when it is missing (features start at different dates)."""
    return "n/a" if pd.isna(value) else format(float(value), spec)  # type: ignore[arg-type]


def pct(value: object) -> str:
    return fmt(value, "+.0%")


def describe(row: pd.Series, crashed: dict[str, float] | None = None) -> str:
    drop = (crashed or {}).get(row["symbol"])
    return (
        f"{row['symbol']} (rank {int(row['turnover_rank'])}): "
        f"funding z {fmt(row['funding_z_30d'], '+.1f')}, "
        f"OI 1d {pct(row['oi_chg_1d'])} 7d {pct(row['oi_chg_7d'])}, "
        f"ret 7d {pct(row['ret_7d'])}, top/global L/S "
        f"{fmt(row['top_position_ls'], '.2f')}/{fmt(row['global_ls'], '.2f')}"
        + (f" ⚠️ {crashes.tag(drop)}" if drop is not None else "")
    )


def matches(panel: pd.DataFrame, rule: Rule) -> pd.DataFrame:
    hits = panel.query(rule.query, engine="python")
    return hits.sort_values(rule.sort, ascending=not rule.descending).head(ROWS_PER_RULE)


def market_line(panel: pd.DataFrame) -> str:
    first = panel.iloc[0]
    trend = "above" if first["btc_close_to_sma50"] > 0 else "below"
    return (
        f"Market: BTC {trend} its 50-day SMA ({pct(first['btc_close_to_sma50'])}), "
        f"BTC 7d {pct(first['btc_ret_7d'])}, members above SMA20 "
        f"{fmt(first['breadth_above_sma20'], '.0%')}, median funding 1d "
        f"{fmt(panel['funding_1d'].median(), '+.4%')}"
    )


def message(day: date, panel: pd.DataFrame, crashed: dict[str, float] | None = None) -> str:
    """One line per coin (in the order of the first rule it meets, then that rule's sort),
    with the tags of every rule it meets and a crash from its 14-day high (crashes.py)."""
    lines = [
        f"🔎 CONTEXT, not a signal - market of {day} (data to {day - timedelta(days=1)}, "
        f"{len(panel)} members)",
        market_line(panel),
    ]
    coins: dict[str, tuple[pd.Series, list[str]]] = {}
    for rule in RULES:
        for _, row in matches(panel, rule).iterrows():
            coins.setdefault(row["symbol"], (row, []))[1].append(rule.tag)
    for row, tags in coins.values():
        lines.append(f"  [{', '.join(tags)}] {describe(row, crashed)}")
    if len(lines) == 2:
        lines.append("No member meets a rule today.")
    return "\n".join(lines)


def utc_now() -> datetime:
    return datetime.now(UTC)


def main(argv: Sequence[str] | None = None, clock: Callable[[], datetime] = utc_now) -> int:
    parser = argparse.ArgumentParser(description="Send today's market context to Telegram.")
    parser.add_argument("--warehouse", type=Path, default=WAREHOUSE)
    parser.add_argument("--out-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--candidates-dir", type=Path, default=CANDIDATES_DIR)
    parser.add_argument("--signals-dir", type=Path, default=SIGNALS_DIR)
    parser.add_argument("--no-telegram", action="store_true")
    parser.add_argument("--nothing-new-exit-code", type=int, default=0)
    args = parser.parse_args(argv)
    now = clock()
    day = now.astimezone(UTC).date()
    out = args.out_dir / f"{day}.txt"
    if out.exists():
        print(f"context of {day} is sent already")
        return args.nothing_new_exit_code
    panel = read_today(args.warehouse, day)
    if panel.empty:
        print(f"no features of {day} yet")
        return args.nothing_new_exit_code
    from signals import candidates

    section, wait = candidates.daily_section(args.warehouse, now, args.candidates_dir)
    if wait:
        print(f"candidates of {day} wait for complete features")
        return args.nothing_new_exit_code
    text = message(day, panel, crashes.read_drops(args.warehouse, panel["symbol"], now))
    from signals import btc

    btc_block = btc.block(args.warehouse, now)
    if btc_block is not None:
        text = f"{btc_block}\n\n{text}"
    block = events_block(args, now)
    if block is not None:
        text = f"{block}\n\n{text}"
    from signals import positions

    held = positions.block(args.warehouse, now, args.signals_dir, args.candidates_dir)
    if held is not None:
        text = f"{held}\n\n{text}"
    report = monitor_report(args, now)
    if report is not None:
        text = f"{report.line}\n\n{text}"
    if section is not None:
        text = f"{section}\n\n{text}"
    print(text)
    if not args.no_telegram:
        from signals import notify

        notify.send(text)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    out.write_text(text + "\n", encoding="utf-8", newline="\n")
    if report is not None:
        for alert in report.messages:
            print(alert)
            if not args.no_telegram:
                from signals import notify

                notify.send(alert)
        if report.state is not None:
            from signals import monitor

            monitor.save_state(args.signals_dir, report.state)
    return 0


def events_block(args: argparse.Namespace, now: datetime) -> str | None:
    """Today's and tomorrow's events (signals/events.py), or None without one. A failure
    becomes the block: the morning message still goes out."""
    from signals import events

    try:
        return events.daily_section(
            args.warehouse, now, args.candidates_dir, args.signals_dir / "log"
        )
    except Exception as error:  # reported in the message, not swallowed
        traceback.print_exc()
        return f"📅 EVENTS failed: {type(error).__name__}: {error}"


@dataclass
class MonitorLine:
    line: str
    messages: list[str]  # sent after the morning message
    state: dict | None  # None: the monitor failed, its alert state stays


def monitor_failure_alert(failure: str) -> str:
    """The ❌ of the DAG's failure alerts (dags/alerting/callbacks.py): the task itself
    succeeds (the morning message is out), so no task callback reports the monitor."""
    lines = ["❌ crypto_pipeline: screener - MONITOR failed"]
    run_id = os.environ.get("AIRFLOW_CTX_DAG_RUN_ID")
    if run_id:
        lines.append(f"run {run_id}")
    lines.append(failure)
    lines.append("the morning message went out without it; the alert state is kept")
    return "\n".join(lines)


def monitor_report(args: argparse.Namespace, now: datetime) -> MonitorLine | None:
    """The monitor's line and alerts, or None with nothing to monitor. A failure becomes
    the line (the morning message still goes out) and keeps the alert state."""
    has_log = (args.signals_dir / "log").exists()
    if not has_log and not (args.candidates_dir / "registry.jsonl").exists():
        return None
    from signals import monitor

    try:
        report = monitor.daily(args.warehouse, now, args.signals_dir, args.candidates_dir)
    except Exception as error:  # reported in the message, not swallowed
        traceback.print_exc()
        failure = f"{type(error).__name__}: {error}"
        return MonitorLine(f"📊 MONITOR failed: {failure}", [monitor_failure_alert(failure)], None)
    return MonitorLine(report.line, report.messages, report.state)


if __name__ == "__main__":
    sys.exit(main())
