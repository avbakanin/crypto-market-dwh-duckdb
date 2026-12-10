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


def test_block_is_one_line_of_the_newest_decision_day(con: duckdb.DuckDBPyConnection) -> None:
    text = btc.section(con, date(2026, 11, 9))  # the 40th daily decision from 2026-10-01
    assert text == (  # every feature = 39 in the factory
        "₿ BTC 90,039 · 24 h +3900.0% · 7 d +3900.0% · 30 d +3900.0% · DVOL 39 - context; "
        "move, leverage and similar days: the ₿ BTC message"
    )


def test_block_leaves_the_risk_table_to_the_btc_message(con: duckdb.DuckDBPyConnection) -> None:
    for table, records in make_btc_risk_rows().items():
        con.register("frame", pd.DataFrame(records))
        con.execute(f"create table marts.{table} as select * from frame")
        con.unregister("frame")
    text = btc.section(con, date(2026, 11, 9))
    assert text is not None
    # The leverage table is in the BTC message of the same run (signals/btc_message.py).
    assert "Expected move" not in text
    assert len(text.splitlines()) == 1


def test_a_floored_forecast_reads_at_least(con: duckdb.DuckDBPyConnection) -> None:
    rows = pd.DataFrame(make_btc_risk_rows()["mart_btc_risk"])
    newest = rows["decision_time"] == rows["decision_time"].max()
    rows.loc[newest & (rows["horizon_hours"] == 336), ["sigma", "sigma_event"]] = [0.05, 0.055]
    con.register("frame", rows)
    con.execute("create table marts.mart_btc_risk as select * from frame")
    con.unregister("frame")
    lines = btc.risk_lines(con)
    assert lines[0] == "Expected move (1 sigma) · leverage surviving 95 / 99 %:"
    assert lines[5].startswith("  7 d ±5.5%: ")
    assert lines[6].startswith("  14 d at least ±5.5%: ")  # its sigma is the 7-day one


def test_no_block_before_the_day_has_features(con: duckdb.DuckDBPyConnection) -> None:
    assert btc.section(con, date(2026, 11, 10)) is None


def test_a_failure_is_the_block(tmp_path: Path) -> None:
    text = btc.block(tmp_path / "missing.duckdb", datetime(2026, 11, 9, tzinfo=UTC))
    assert text is not None and text.startswith("₿ BTC failed: ")
