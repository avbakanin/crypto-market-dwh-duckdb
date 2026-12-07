"""Tests for the crash warning: the last close against the 14-day high, text only."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

from signals import crashes

NOW = datetime(2026, 12, 7, 0, 7, tzinfo=UTC)


def warehouse(path: Path | str = ":memory:") -> duckdb.DuckDBPyConnection:
    """Hourly candles: (symbol, hours before NOW's hour, high, close)."""
    con = duckdb.connect(str(path))
    con.execute("set TimeZone = 'UTC'")
    con.execute("create schema staging")
    con.execute(
        "create table staging.int_um__klines_1h (symbol varchar, open_time timestamptz, "
        "high_price decimal(38, 12), close_price decimal(38, 12))"
    )
    hour = NOW.replace(minute=0)
    candles = [
        ("DUMP", 300, 20.0, 19.0),  # the 14-day high
        ("DUMP", 1, 0.5, 0.4),  # the last close: -98 %
        ("EDGE", 200, 10.0, 10.0),
        ("EDGE", 1, 2.0, 2.0),  # exactly -80 %: warned
        ("MILD", 200, 10.0, 10.0),
        ("MILD", 1, 2.1, 2.1),  # -79 %: not
        ("OLD", 14 * 24 + 1, 100.0, 100.0),  # the high before the 14 days: not counted
        ("OLD", 5, 10.0, 10.0),
        ("OLD", 1, 9.0, 9.0),
        ("LATE", 100, 10.0, 10.0),
        ("LATE", 1, 9.0, 9.0),
        ("LATE", 0, 1.0, 1.0),  # the hour of NOW is not closed: not read
    ]
    con.executemany(
        "insert into staging.int_um__klines_1h values (?, ?, ?, ?)",
        [(s, hour - timedelta(hours=h), high, close) for s, h, high, close in candles],
    )
    return con


def test_drops_warn_from_minus_80_percent_of_the_14_day_high_only() -> None:
    con = warehouse()
    symbols = ["DUMP", "EDGE", "MILD", "OLD", "LATE", "NONE"]
    found = crashes.drops(con, symbols, NOW)
    assert sorted(found) == ["DUMP", "EDGE"]
    assert found["DUMP"] == pytest.approx(0.4 / 20 - 1)
    assert found["EDGE"] == pytest.approx(-0.8)
    assert crashes.drops(con, ["MILD"], NOW) == {}
    assert crashes.drops(con, [], NOW) == {}


def test_note_names_the_crashed_in_the_given_order() -> None:
    found = {"B": -0.9, "A": -0.975}
    assert crashes.note(found, ["A", "C", "B", "A"]) == (
        "⚠️ crashed from the 14 d high (pump-and-dump?): A -98%, B -90% - the rules are unchanged"
    )
    assert crashes.note(found, ["C"]) is None
    assert crashes.tag(-0.975) == "-98% from its 14 d high"


def test_read_drops_opens_the_warehouse_and_is_quiet_without_it(tmp_path: Path) -> None:
    path = tmp_path / "w.duckdb"
    warehouse(path).close()
    assert list(crashes.read_drops(path, ["DUMP", "MILD"], NOW)) == ["DUMP"]
    assert crashes.read_drops(tmp_path / "missing.duckdb", ["DUMP"], NOW) == {}
