"""The BTC block of the morning message (signals/btc.py) on the BTC tab's marts."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from signals import btc
from tests.factories import make_btc_risk_rows, make_btc_rows


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duckdb.connect()
    connection.execute("create schema marts; set search_path = 'marts'")
    for table, records in make_btc_rows().items():
        frame = pd.DataFrame(records)
        connection.register("frame", frame)
        connection.execute(f"create table marts.{table} as select * from frame")
        connection.unregister("frame")
    yield connection
    connection.close()


def test_block_of_the_newest_decision_day(con: duckdb.DuckDBPyConnection) -> None:
    text = btc.section(con, date(2026, 11, 9))  # the 40th daily decision from 2026-10-01
    assert text is not None
    lines = text.splitlines()
    assert lines[0] == "₿ BTC - context, not a signal"
    assert lines[1].startswith("90,039 (24 h +3900.0%")  # every feature = 39 in the factory
    # Every labelled decision: mean (18.5 - 20) / 1000, 17 of 38 win, MAE -10 %: 9.1x.
    assert "always long -0.2% (wins 45%), 90 % of longs survived 9.1x" in text
    # rv_30d = the row number: the top quintile, rows 32 .. 37 with outcomes.
    assert "realized vol 30 d (daily) 74509% a year (percentile 100%): long +1.5% " in text
    # close_to_sma200 is 0.1 on every row: one quintile, every decision.
    assert "close vs SMA 200 +10% (percentile 100%): long -0.2% (wins 45%, n 38)" in text
    assert len(lines) == 8


def test_block_with_the_risk_mart(con: duckdb.DuckDBPyConnection) -> None:
    for table, records in make_btc_risk_rows().items():
        con.register("frame", pd.DataFrame(records))
        con.execute(f"create table marts.{table} as select * from frame")
        con.unregister("frame")
    text = btc.section(con, date(2026, 11, 9))
    assert text is not None
    assert "Expected move (1 sigma) · leverage surviving 95 / 99 %:" in text
    assert "  4 h ±1.0%: long 9.9x / <1x, short 3.2x / 1.0x" in text  # rounded down
    assert "  14 d ±6.6%: long 9.9x / <1x, short 3.2x / 1.0x" in text  # sigma_event
    assert "  incl. FOMC 11-06 19:00 (UTC) in the hold" in text
    assert len(text.splitlines()) == 8 + 8


def test_no_block_before_the_day_has_features(con: duckdb.DuckDBPyConnection) -> None:
    assert btc.section(con, date(2026, 11, 10)) is None


def test_a_failure_is_the_block(tmp_path: Path) -> None:
    text = btc.block(tmp_path / "missing.duckdb", datetime(2026, 11, 9, tzinfo=UTC))
    assert text is not None and text.startswith("₿ BTC failed: ")
