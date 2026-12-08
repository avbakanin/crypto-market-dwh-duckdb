"""The EVENTS block of the morning message: today's and tomorrow's macro events and what
usually followed them (docs/events.md). Context, not a signal.

Reads the marts of the event calendar (fct_market_events, mart_market_event_summary,
fct_market_event_windows) and the open paper positions (marts.fct_signal_log with the
journal's days it has not loaded yet, the candidates' status.json): positions held through
an event are listed under it. No event
today or tomorrow, no block. The numbers come from dbt (mart_market_event_summary); this
module only picks and formats them, for the message and for the MCP server's `events`.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

ENTRY_DELAY = timedelta(hours=1)  # signals/journal.py: entry at 01:00 UTC of the decision day
SYMBOL = "BTCUSDT"
SECOND_SYMBOL = "ETHUSDT"
LEVERAGE = 10  # survival shown in the message (the summary has 3x, 5x and 10x)
MIN_GROUP_EVENTS = 10  # a group line needs its median's interval
LAST_EVENTS = 3
NAMES = {
    "FOMC": "FOMC rate decision",
    "CPI": "US CPI",
    "NFP": "US payrolls (NFP)",
    "OPEX": "Deribit option expiry",
}
GROUPS = {
    "yields_up": "2y yield up",
    "yields_down": "2y yield down",
    "flat": "2y yield flat",
    "hike": "hike",
    "cut": "cut",
    "hold": "hold",
    "quarterly": "quarterly",
    "monthly": "monthly",
}
# The groups worth a line per type: the market's surprise (both directions: it is not known
# before) for the releases - the decision adds little for FOMC, most holds were expected -
# and the expiry's own size.
MESSAGE_GROUPINGS = {"FOMC": "yields", "CPI": "yields", "NFP": "yields", "OPEX": "detail"}


@dataclass(frozen=True)
class Position:
    stream: str  # "forward test" or "candidate"
    symbol: str
    side: str
    entry: datetime
    exit: datetime


@dataclass
class Calendar:
    events: pd.DataFrame  # fct_market_events
    summary: pd.DataFrame  # mart_market_event_summary
    windows: pd.DataFrame  # event windows of fct_market_event_windows


def load(con: Any, prefix: str = "marts.") -> Calendar:
    """The calendar's marts from the warehouse (prefix "marts.") or a mart export ("")."""
    events = con.execute(f"select * from {prefix}fct_market_events order by event_time_utc").df()
    summary = con.execute(f"select * from {prefix}mart_market_event_summary").df()
    windows = con.execute(
        f"select * from {prefix}fct_market_event_windows where window_kind = 'event'"
    ).df()
    events["event_time_utc"] = pd.to_datetime(events["event_time_utc"], utc=True)
    return Calendar(events, summary, windows)


def entry_time(day: Any) -> datetime:
    return datetime.combine(date.fromisoformat(str(day)[:10]), time(), tzinfo=UTC) + ENTRY_DELAY


def aware(value: Any) -> datetime:
    """A timestamptz from DuckDB (pandas Timestamp) as an aware datetime in UTC."""
    return datetime.fromisoformat(str(value)).astimezone(UTC)


def side_text(side: Any, hedge_ratio: Any) -> str:
    return f"{side}, hedged" if (hedge_ratio or 0) > 0 else str(side)


def positions(
    con: Any, candidates_status: dict[str, Any], journal_rows: Iterable[dict[str, Any]] = ()
) -> list[Position]:
    """Open paper positions: forward-test trades without an outcome, candidate entries not
    closed (their exit: decision day + horizon, at the entry hour). The mart is built
    before the day's decisions are logged: `journal_rows` (journal.read_all) adds the
    trades of days newer than the mart's newest."""
    log = con.execute(
        "select decision_date, symbol, side, hedge_ratio, planned_exit_time "
        "from marts.fct_signal_log where status = 'trade' and outcome_status = 'open'"
    ).df()
    out = [
        Position(
            "forward test",
            str(r.symbol),
            side_text(r.side, r.hedge_ratio),
            entry_time(r.decision_date),
            aware(r.planned_exit_time),
        )
        for r in log.itertuples()
    ]
    newest = con.execute("select max(decision_date) from marts.fct_signal_log").fetchone()[0]
    for r in journal_rows:
        if r.get("status") != "trade" or (newest is not None and r["decision_date"] <= newest):
            continue
        out.append(
            Position(
                "forward test",
                r["symbol"],
                side_text(r["side"], r.get("hedge_ratio")),
                entry_time(r["decision_date"]),
                aware(r["exit_time"]),
            )
        )
    for e in candidates_status.get("entries", []):
        if e.get("closed"):
            continue
        entry = entry_time(e["decision_date"])
        out.append(
            Position(
                "candidate",
                e["symbol"],
                e["side"],
                entry,
                entry + timedelta(days=int(e["horizon_days"])),
            )
        )
    return out


def read_status(candidates_dir: Path) -> dict[str, Any]:
    path = candidates_dir / "status.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


# --- formatting -------------------------------------------------------------------------


def missing(value: Any) -> bool:
    return value is None or bool(pd.isna(value))


def pct(value: Any, signed: bool = True) -> str:
    if missing(value):
        return "n/a"
    return format(float(value), "+.1%" if signed else ".1%")


def share(value: Any) -> str:
    return "n/a" if missing(value) else f"{float(value):.0%}"


def times(value: Any) -> str:
    return "n/a" if missing(value) else f"×{float(value):.1f}"


def interval(row: pd.Series) -> str:
    if missing(row.get("ret_24h_low")) or missing(row.get("ret_24h_high")):
        return ""
    return f" [{pct(row['ret_24h_low'])}; {pct(row['ret_24h_high'])}]"


def yield_text(event: pd.Series) -> str:
    bp = event.get("dgs2_change_bp")
    return "" if bp is None or missing(bp) else f"2y {int(bp):+d}bp"


def when(moment: datetime, day: date) -> str:
    label = "Today" if moment.date() == day else "Tomorrow"
    return f"{label} {moment:%H:%M} UTC ({moment + timedelta(hours=1):%H:%M} UTC+1)"


def summary_row(summary: pd.DataFrame, kind: str, grouping: str, group: str, symbol: str):
    rows = summary.loc[
        (summary["event_type"] == kind)
        & (summary["grouping"] == grouping)
        & (summary["group_value"] == group)
        & (summary["symbol"] == symbol)
    ]
    return None if rows.empty else rows.iloc[0]


def stats_lines(cal: Calendar, kind: str, detail: str | None = None) -> list[str]:
    """What usually happened around this type: BTC in full, the surprise groups (an
    expiry: its own size), ETH in one line."""
    lines: list[str] = []
    row = summary_row(cal.summary, kind, "all", "all", SYMBOL)
    if row is None or int(row["n_events"]) == 0:
        return ["  no past event with complete prices yet"]
    past = cal.events.loc[cal.events["event_id"].isin(cal.windows["event_id"])]
    years = past.loc[past["event_type"] == kind, "event_time_utc"].dt.year
    span = f"{years.min()}-{years.max()}" if len(years) else ""
    lev = LEVERAGE
    lines.append(
        f"  BTC {span}, n={int(row['n_events'])}: move 4h {times(row['ratio_abs_ret_4h'])} "
        f"of usual (median |4h| {pct(row['abs_ret_4h'], False)} vs "
        f"{pct(row['base_abs_ret_4h'], False)}), 24h {times(row['ratio_abs_ret_24h'])}"
    )
    lines.append(
        f"  24h: up {share(row['up_share_24h'])}, median {pct(row['ret_24h'])}{interval(row)}"
    )
    lines.append(
        f"  {lev}x survived 24h: long {share(row[f'survive_long_{lev}x'])} / short "
        f"{share(row[f'survive_short_{lev}x'])} (usual "
        f"{share(row[f'base_survive_long_{lev}x'])} / {share(row[f'base_survive_short_{lev}x'])})"
    )
    wanted = [detail] if kind == "OPEX" else ["yields_up", "yields_down"]
    groups = cal.summary.loc[
        (cal.summary["event_type"] == kind)
        & (cal.summary["grouping"] == MESSAGE_GROUPINGS[kind])
        & (cal.summary["group_value"].isin(wanted))
        & (cal.summary["symbol"] == SYMBOL)
        & (cal.summary["n_events"] >= MIN_GROUP_EVENTS)
    ].sort_values("group_value", ascending=False)
    for _, g in groups.iterrows():
        lines.append(
            f"  {GROUPS.get(g['group_value'], g['group_value'])} (n={int(g['n_events'])}): "
            f"24h median {pct(g['ret_24h'])}{interval(g)}, up {share(g['up_share_24h'])}, "
            f"move 4h {times(g['ratio_abs_ret_4h'])}"
        )
    eth = summary_row(cal.summary, kind, "all", "all", SECOND_SYMBOL)
    if eth is not None:
        lines.append(
            f"  ETH: move 4h {times(eth['ratio_abs_ret_4h'])}, "
            f"24h {times(eth['ratio_abs_ret_24h'])}, 24h median {pct(eth['ret_24h'])}"
        )
    return lines


def last_lines(cal: Calendar, kind: str, before: datetime) -> str | None:
    btc = cal.windows.loc[cal.windows["symbol"] == SYMBOL].set_index("event_id")
    past = cal.events.loc[
        (cal.events["event_type"] == kind) & (cal.events["event_time_utc"] < before)
    ].tail(LAST_EVENTS)
    parts = []
    for _, e in past.iloc[::-1].iterrows():
        bits = [b for b in (e.get("outcome_text"), yield_text(e)) if isinstance(b, str) and b]
        ret = btc["ret_24h"].get(e["event_id"]) if e["event_id"] in btc.index else None
        bits.append(f"BTC 24h {pct(ret)}")
        parts.append(f"{e['event_time_utc']:%Y-%m-%d} " + ", ".join(bits))
    return "  Last: " + " · ".join(parts) if parts else None


def through(held: list[Position], moment: datetime) -> str | None:
    """Open paper positions held through the moment, counted per stream and side."""
    hit = [p for p in held if p.entry <= moment < p.exit]
    if not hit:
        return None
    parts = []
    for stream in ("forward test", "candidate"):
        mine = [p for p in hit if p.stream == stream]
        if not mine:
            continue
        longs = sum(p.side.startswith("long") for p in mine)
        parts.append(f"{stream} {len(mine)} ({longs} long, {len(mine) - longs} short)")
    return f"  Paper positions held through it: {'; '.join(parts)}"


def section(now: datetime, cal: Calendar, held: list[Position]) -> str | None:
    """The block for the message of `now`'s UTC day, or None without an event today or
    tomorrow."""
    day = now.astimezone(UTC).date()
    start = datetime.combine(day, time(), tzinfo=UTC)
    soon = cal.events.loc[
        (cal.events["event_time_utc"] >= start)
        & (cal.events["event_time_utc"] < start + timedelta(days=2))
    ]
    if soon.empty:
        return None
    lines = ["📅 EVENTS - context, not a signal"]
    for _, e in soon.iterrows():
        moment = e["event_time_utc"].to_pydatetime()
        detail = f" ({e['detail']})" if e["event_type"] == "OPEX" else ""
        lines.append(f"{when(moment, day)}: {NAMES[e['event_type']]}{detail}")
        lines += stats_lines(cal, e["event_type"], e["detail"])
        last = last_lines(cal, e["event_type"], moment)
        if last:
            lines.append(last)
        held_line = through(held, moment)
        if held_line:
            lines.append(held_line)
    later = cal.events.loc[
        (cal.events["event_time_utc"] >= start + timedelta(days=2))
        & (cal.events["event_type"] != "OPEX")
    ]
    if not later.empty:
        nxt = later.iloc[0]
        lines.append(f"Next: {NAMES[nxt['event_type']]} {nxt['event_time_utc']:%Y-%m-%d %H:%M} UTC")
    return "\n".join(lines)


def daily_section(
    warehouse: Path, now: datetime, candidates_dir: Path, log_dir: Path | None = None
) -> str | None:
    """The block from the warehouse (the screener's morning run); `log_dir`, the forward
    test's journal, adds the day logged after the build."""
    from research import engine
    from signals import journal

    rows = journal.read_all(log_dir) if log_dir is not None and log_dir.is_dir() else []
    with engine.connect(warehouse) as con:
        cal = load(con)
        held = positions(con, read_status(candidates_dir), rows)
    return section(now, cal, held)
