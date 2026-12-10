"""The BTC line of the morning message (docs/btc_track.md): where BTC stands, one line. The
expected move, the leverage, similar days and crashes are in the BTC message of the same run
(signals/btc_message.py); the quintile table "what followed days like today" is on the BTC
tab and in MCP. Context, not a signal.
"""

from __future__ import annotations

import traceback
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from dashboard import data as marts

# A forecast this close to the shorter hold's is the running maximum's floor (btc_vol).
FLOOR_TOLERANCE = 1e-9


def percent(value: Any, signed: bool = True) -> str:
    if value is None or pd.isna(value):
        return "-"
    return f"{value:+.1%}" if signed else f"{value:.1%}"


def risk_lines(con: duckdb.DuckDBPyConnection, price: float | None = None) -> list[str]:
    """Expected move (1 sigma, with the FOMC / CPI inside the hold; the price range at
    `price`) and the leverage a long or short survived with 95 / 99 % probability, per
    horizon; [] without mart_btc_risk. A hold whose forecast is floored at the shorter
    hold's (the running maximum: its own model forecasts less) reads "at least ±"."""
    found = con.execute(
        "select count(*) from information_schema.tables where table_name = ?", [marts.BTC_RISK]
    ).fetchone()
    if not found or not found[0]:
        return []
    risk = marts.btc_risk(con)
    if risk.empty:
        return []
    head = "Expected move (1 sigma" + (", price range" if price else "") + ")"
    lines = [f"{head} · leverage surviving 95 / 99 %:"]
    lev = marts.leverage_text
    previous = None
    for r in risk.to_dict("records"):
        floored = previous is not None and abs(r["sigma"] - previous) <= FLOOR_TOLERANCE
        previous = r["sigma"]
        sigma = r["sigma_event"]
        move = f"{'at least ' if floored else ''}±{sigma:.1%}"
        if price:
            move += f" ({price * (1 - sigma):,.0f}-{price * (1 + sigma):,.0f})"
        lines.append(
            f"  {marts.BTC_RISK_HORIZONS[int(r['horizon_hours'])]} {move}: "
            f"long {lev(r['lev_long_p95'])} / {lev(r['lev_long_p99'])}, "
            f"short {lev(r['lev_short_p95'])} / {lev(r['lev_short_p99'])}"
        )
    # Every hold starts at T+1h, so a shorter hold's events (in time order) lead a longer
    # one's: first-seen order is time order (sorting the text put CPI before an earlier FOMC).
    events = list(
        dict.fromkeys(e for v in risk["events_in_window"].dropna() for e in str(v).split(", "))
    )
    if events:
        lines.append(f"  incl. {', '.join(events)} (UTC) in the hold")
    return lines


def section(con: duckdb.DuckDBPyConnection, day: date) -> str | None:
    """The line of decision day `day`, or None before its features exist. `con` resolves
    the marts' bare names (search_path marts, or a snapshot of the export)."""
    latest = marts.btc_latest(con, "1d")
    if latest is None or pd.Timestamp(latest["decision_date"]).date() != day:
        return None
    hour = marts.btc_latest(con, "3h")
    price = hour["close_price"] if hour is not None else latest["close_price"]
    ret_24h = hour["ret_24h"] if hour is not None else latest["ret_1d"]
    parts = [
        f"₿ BTC {price:,.0f}",
        f"24 h {percent(ret_24h)}",
        f"7 d {percent(latest['ret_7d'])}",
        f"30 d {percent(latest['ret_30d'])}",
    ]
    if latest.get("dvol_btc") is not None and not pd.isna(latest["dvol_btc"]):
        parts.append(f"DVOL {latest['dvol_btc']:.0f}")
    return " · ".join(parts) + " - context; move, leverage and similar days: the ₿ BTC message"


def daily_section(warehouse: Path, now: datetime) -> str | None:
    """The line from the warehouse (the screener's morning run); None without the BTC marts."""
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
    """daily_section, a failure reported as the line: the morning message still goes out."""
    try:
        return daily_section(warehouse, now)
    except Exception as error:  # reported in the message, not swallowed
        traceback.print_exc()
        return f"₿ BTC failed: {type(error).__name__}: {error}"
