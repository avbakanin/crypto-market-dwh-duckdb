"""The BTC block of the morning message (docs/btc_track.md): where BTC stands and what
followed days like today over 14 days, from the BTC tab's queries (dashboard/data.py) run
on the warehouse's marts. Context, not a signal: the three features of the message are
fixed here, not picked by their result, and the quintiles are of the whole history.
"""

from __future__ import annotations

import traceback
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from dashboard import data as marts

HORIZON = "14d"
# The message's features and how their value reads.
FEATURES = {
    "close_to_sma200": lambda v: f"{v:+.0%}",
    "drawdown_365d": lambda v: f"{v:+.0%}",
    "rv_30d": lambda v: f"{v * 365**0.5:.0%} a year",
}


def percent(value: Any, signed: bool = True) -> str:
    if value is None:
        return "-"
    return f"{value:+.1%}" if signed else f"{value:.1%}"


def leverage(mae_p10: Any) -> str:
    lev = marts.max_leverage(mae_p10)
    return "-" if lev is None else f"{lev:.1f}x"


def risk_lines(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Expected move (1 sigma, with the FOMC / CPI inside the hold) and the leverage a long
    or short survived with 95 / 99 % probability, per horizon; [] without mart_btc_risk."""
    found = con.execute(
        "select count(*) from information_schema.tables where table_name = ?", [marts.BTC_RISK]
    ).fetchone()
    if not found or not found[0]:
        return []
    risk = marts.btc_risk(con)
    if risk.empty:
        return []
    lines = ["Expected move (1 sigma) · leverage surviving 95 / 99 %:"]
    lev = marts.leverage_text
    for r in risk.to_dict("records"):
        lines.append(
            f"  {marts.BTC_RISK_HORIZONS[int(r['horizon_hours'])]} ±{r['sigma_event']:.1%}: "
            f"long {lev(r['lev_long_p95'])} / {lev(r['lev_long_p99'])}, "
            f"short {lev(r['lev_short_p95'])} / {lev(r['lev_short_p99'])}"
        )
    events = sorted({e for v in risk["events_in_window"].dropna() for e in str(v).split(", ")})
    if events:
        lines.append(f"  incl. {', '.join(events)} (UTC) in the hold")
    return lines


def section(con: duckdb.DuckDBPyConnection, day: date) -> str | None:
    """The block of decision day `day`, or None before its features exist. `con` resolves
    the marts' bare names (search_path marts, or a snapshot of the export)."""
    latest = marts.btc_latest(con, "1d")
    if latest is None or pd.Timestamp(latest["decision_date"]).date() != day:
        return None
    hour = marts.btc_latest(con, "3h")
    price = hour["close_price"] if hour is not None else latest["close_price"]
    ret_24h = hour["ret_24h"] if hour is not None else latest["ret_1d"]
    lines = [
        "₿ BTC - context, not a signal",
        f"{price:,.0f} (24 h {percent(ret_24h)}, 7 d {percent(latest['ret_7d'])}, "
        f"30 d {percent(latest['ret_30d'])}), {percent(latest['drawdown_365d'])} from the "
        "365 d high",
    ]
    extra = []
    if latest["rv_30d"] is not None:
        extra.append(f"vol 30 d {latest['rv_30d'] * 365**0.5:.0%} a year")
    if latest["dvol_btc"] is not None:
        extra.append(f"DVOL {latest['dvol_btc']:.0f}")
    if latest["funding_7d"] is not None:
        extra.append(f"funding 7 d {percent(latest['funding_7d'], signed=True)}")
    if extra:
        lines.append(" · ".join(extra))
    lines += risk_lines(con)
    base = marts.btc_baseline(con, "1d", HORIZON)
    lines.append("Next 14 d after a decision since 2015, net of costs and funding:")
    lines.append(
        f"  always long {percent(base['mean_long'])} (wins {base['hit_long']:.0%}), "
        f"90 % of longs survived {leverage(base['mae_long_p10'])}"
    )
    situation = marts.btc_situation(con, "1d", HORIZON).set_index("feature")
    for feature, shown in FEATURES.items():
        if feature not in situation.index:
            continue
        row = situation.loc[feature]
        lines.append(
            f"  {marts.BTC_DAILY_FEATURES[feature]} {shown(row['now'])} (percentile "
            f"{row['percentile']:.0%}): long {percent(row['mean_long'])} (wins "
            f"{row['hit_long']:.0%}, n {row['n']:.0f}), 90 % survived "
            f"{leverage(row['mae_long_p10'])}"
        )
    return "\n".join(lines)


def daily_section(warehouse: Path, now: datetime) -> str | None:
    """The block from the warehouse (the screener's morning run); None without the BTC marts."""
    from research import engine

    with engine.connect(warehouse) as con:
        built = con.execute(
            "select count(*) from information_schema.tables "
            "where table_schema = 'marts' and table_name = ?",
            [marts.BTC_DAILY],
        ).fetchone()
        if not built or not built[0]:
            return None  # a warehouse built before the BTC track
        con.execute("set search_path = 'marts'")
        return section(con, now.astimezone(UTC).date())


def block(warehouse: Path, now: datetime) -> str | None:
    """daily_section, a failure reported as the block: the morning message still goes out."""
    try:
        return daily_section(warehouse, now)
    except Exception as error:  # reported in the message, not swallowed
        traceback.print_exc()
        return f"₿ BTC failed: {type(error).__name__}: {error}"
