from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from research import check_labels

SOURCE_SQL = (
    "select decision_date, symbol, horizon_days, net_return_long from staging.rebuilt order by all;"
)


def at(hour: int, minute: int, day: int = 4) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=UTC)


def make_warehouse(path: Path, incremental: list[tuple], rebuilt: list[tuple]) -> Path:
    with duckdb.connect(str(path)) as con:
        for schema, table, rows in (
            ("marts", "fct_um_forward_returns", incremental),
            ("staging", "rebuilt", rebuilt),
        ):
            con.execute(f"create schema if not exists {schema}")
            con.execute(
                f"create table {schema}.{table} (decision_date date, symbol varchar, "
                "horizon_days integer, net_return_long decimal(38, 12))"
            )
            if rows:
                con.executemany(f"insert into {schema}.{table} values (?, ?, ?, ?)", rows)
    return path


ROWS = [
    ("2026-11-01", "AAAUSDT", 1, 0.01),
    ("2026-11-01", "AAAUSDT", 14, -0.02),
    ("2026-11-02", "BBBUSDT", 1, 0.03),
]


@pytest.mark.parametrize(
    ("now", "last", "following"),
    [
        (at(0, 0), at(21, 7, day=3), at(0, 7)),
        (at(0, 7), at(0, 7), at(3, 7)),
        (at(12, 20), at(12, 7), at(15, 7)),
        (at(23, 59), at(21, 7), at(0, 7, day=5)),
    ],
)
def test_last_and_next_run(now, last, following):
    assert check_labels.last_and_next_run(now) == (last, following)


@pytest.mark.parametrize(
    ("now", "refused"),
    [
        (at(12, 10), True),  # the run writes
        (at(12, 51), True),
        (at(12, 52), False),
        (at(14, 52), False),
        (at(14, 53), True),  # the next run is near
        (at(0, 1), True),
    ],
)
def test_too_close_to_run(now, refused):
    assert (check_labels.too_close_to_run(now) is not None) == refused


def test_same_rows(tmp_path):
    warehouse = make_warehouse(tmp_path / "crypto_dwh.duckdb", ROWS, ROWS)
    before = warehouse.read_bytes()
    result = check_labels.compare(warehouse, SOURCE_SQL, "1GiB", tmp_path)
    assert result.same
    assert (result.incremental_rows, result.full_rows) == (3, 3)
    assert warehouse.read_bytes() == before  # read-only


def test_differences_both_ways(tmp_path):
    changed = [*ROWS[:2], ("2026-11-02", "BBBUSDT", 1, 0.031)]
    warehouse = make_warehouse(tmp_path / "crypto_dwh.duckdb", ROWS, changed)
    result = check_labels.compare(warehouse, SOURCE_SQL, "1GiB", tmp_path)
    assert (result.only_incremental, result.only_full) == (1, 1)
    assert [e[0] for e in result.examples] == ["full", "incremental"]
    assert {e[1:] for e in result.examples} == {(datetime(2026, 11, 2).date(), "BBBUSDT", 1)}


def test_a_duplicate_is_a_difference(tmp_path):
    warehouse = make_warehouse(tmp_path / "crypto_dwh.duckdb", [*ROWS, ROWS[0]], ROWS)
    result = check_labels.compare(warehouse, SOURCE_SQL, "1GiB", tmp_path)
    assert (result.only_incremental, result.only_full) == (1, 0)


def test_missing_rows_in_the_incremental_table(tmp_path):
    warehouse = make_warehouse(tmp_path / "crypto_dwh.duckdb", ROWS[:2], ROWS)
    result = check_labels.compare(warehouse, SOURCE_SQL, "1GiB", tmp_path)
    assert (result.only_incremental, result.only_full) == (0, 1)


def test_other_columns_fail(tmp_path):
    warehouse = make_warehouse(tmp_path / "crypto_dwh.duckdb", ROWS, ROWS)
    with pytest.raises(RuntimeError, match="columns differ"):
        check_labels.compare(
            warehouse, "select decision_date, symbol from staging.rebuilt", "1GiB", tmp_path
        )


def test_main_exit_codes(tmp_path, capsys):
    same = make_warehouse(tmp_path / "same.duckdb", ROWS, ROWS)
    differs = make_warehouse(tmp_path / "differs.duckdb", ROWS, ROWS[:2])
    compiled = []

    def compiler(warehouse, work):
        compiled.append(warehouse)
        return SOURCE_SQL

    def run(warehouse, *extra, now=None):
        return check_labels.main(
            ["--warehouse", str(warehouse), "--memory-limit", "1GiB", *extra],
            clock=lambda: now or at(13, 0),
            compiler=compiler,
        )

    assert run(same) == 0
    assert "OK" in capsys.readouterr().out
    assert run(differs) == 1
    assert "only incremental 1, only full 0" in capsys.readouterr().out
    assert run(same, now=at(12, 8)) == 2
    assert len(compiled) == 2  # refused before compiling
    assert run(same, "--force", now=at(12, 8)) == 0
