"""Coins far below their recent high, the aftermath of a pump-and-dump: a warning in the
messages' text only. No rule, model or log sees it (the paper tests stay as registered)."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

CRASH_DAYS = 14
CRASH_DROP = -0.80  # the last close at most 20 % of the highest high


def drops(con: Any, symbols: Iterable[str], now: datetime) -> dict[str, float]:
    """The symbols whose last hourly close by `now` (candles closed by then) is CRASH_DROP
    or more below the highest high of the CRASH_DAYS before: symbol -> close / high - 1."""
    wanted = sorted(set(symbols))
    if not wanted:
        return {}
    rows = con.execute(
        "select symbol, arg_max(close_price, open_time)::double / max(high_price)::double - 1 "
        "from staging.int_um__klines_1h where open_time >= ? and open_time <= ? "
        "and symbol in (select unnest(?)) group by symbol",
        [now - timedelta(days=CRASH_DAYS), now - timedelta(hours=1), wanted],
    ).fetchall()
    return {s: float(d) for s, d in rows if d is not None and d <= CRASH_DROP}


def read_drops(warehouse: Path, symbols: Iterable[str], now: datetime) -> dict[str, float]:
    """drops() from the warehouse; {} when it cannot be read (a warning must not stop the
    message it sits in)."""
    import duckdb

    try:
        with duckdb.connect(str(warehouse), read_only=True) as con:
            con.execute("set TimeZone = 'UTC'")
            return drops(con, symbols, now)
    except duckdb.Error as error:
        print(f"crashes: not checked ({type(error).__name__}: {error})")
        return {}


def tag(drop: float) -> str:
    return f"{drop:+.0%} from its {CRASH_DAYS} d high"


def note(found: dict[str, float], symbols: Iterable[str]) -> str | None:
    """One line for the crashed ones among `symbols`, in their order."""
    listed = [s for s in dict.fromkeys(symbols) if s in found]
    if not listed:
        return None
    coins = ", ".join(f"{s} {found[s]:+.0%}" for s in listed)
    return (
        f"⚠️ crashed from the {CRASH_DAYS} d high (pump-and-dump?): {coins} - "
        "the rules are unchanged"
    )
