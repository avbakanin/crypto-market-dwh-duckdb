"""Check the incremental labels against a full rebuild, read-only (once a month, locally).

marts.fct_um_forward_returns is incremental: a run recomputes only its newest decision
days (dbt/models/marts/fct_um_forward_returns.sql). This compiles the model's full-refresh
SQL with dbt, runs it into a temporary table of a read-only connection to the warehouse
and compares the two both ways with EXCEPT ALL. Nothing is written to the warehouse or
to dbt/target; the full rebuild needs ~6 GiB and spills to --temp-dir, so it runs on the
host, not in the pipeline's container.

The read-only connection holds a lock the pipeline's writers wait on in vain: the check
refuses to start near a DAG run (every 3 hours at :07 UTC) unless --force (the DAG is
paused).

Exit codes: 0 the same rows, 1 differences, 2 not run (too close to a run, warehouse busy).

    python -m research.check_labels
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
WAREHOUSE = PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
DBT_PROJECT = PROJECT_ROOT / "dbt"
MODEL = "fct_um_forward_returns"
TABLE = f"marts.{MODEL}"
KEY = ("decision_date", "symbol", "horizon_days")

# The DAG's schedule (dags/crypto_pipeline.py, own mode): every RUN_EVERY_HOURS at :07.
RUN_EVERY_HOURS = 3
RUN_MINUTE = 7
# Its writers (load_raw, dbt_build) finish within ~25 min; the check takes ~3 min.
AFTER_RUN = timedelta(minutes=45)
BEFORE_RUN = timedelta(minutes=15)


@dataclass(frozen=True)
class Result:
    incremental_rows: int
    full_rows: int
    only_incremental: int
    only_full: int
    examples: list[tuple]  # keys of differing rows, (side, decision_date, symbol, horizon)

    @property
    def same(self) -> bool:
        return self.only_incremental == 0 and self.only_full == 0


def last_and_next_run(now: datetime) -> tuple[datetime, datetime]:
    now = now.astimezone(UTC)
    day = now.replace(hour=0, minute=RUN_MINUTE, second=0, microsecond=0)
    if now < day:
        day -= timedelta(days=1)
    step = timedelta(hours=RUN_EVERY_HOURS)
    last = day + step * ((now - day) // step)
    return last, last + step


def too_close_to_run(now: datetime) -> str | None:
    """Why not to open the warehouse now, or None."""
    last, following = last_and_next_run(now)
    if now - last < AFTER_RUN:
        return f"the DAG run of {last:%H:%M} UTC may still write"
    if following - now < BEFORE_RUN:
        return f"the DAG run of {following:%H:%M} UTC starts soon"
    return None


def compile_full_refresh(warehouse: Path, work: Path) -> str:
    """The model's full-refresh SELECT, compiled by dbt against an empty database file of
    the warehouse's name (the compiled SQL names the database by the file's stem), so dbt
    never opens the warehouse itself."""
    stand_in = work / "db" / warehouse.name
    stand_in.parent.mkdir(parents=True, exist_ok=True)
    target = work / "target"
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    command = [
        str(dbt), "compile", "--full-refresh", "--select", MODEL,
        "--project-dir", str(DBT_PROJECT), "--profiles-dir", str(DBT_PROJECT),
        "--target-path", str(target), "--log-path", str(work / "logs"),
        "--no-partial-parse", "--quiet",
    ]  # fmt: skip
    env = {**os.environ, "DUCKDB_PATH": str(stand_in)}
    subprocess.run(command, check=True, env=env, cwd=PROJECT_ROOT, stdout=subprocess.DEVNULL)
    found = list(target.glob(f"compiled/**/{MODEL}.sql"))
    if len(found) != 1:
        raise RuntimeError(f"compiled {MODEL}.sql not found under {target}")
    return found[0].read_text(encoding="utf-8")


def compare(
    warehouse: Path, sql: str, memory_limit: str, temp_dir: Path, threads: int = 4
) -> Result:
    import duckdb

    config = {
        "memory_limit": memory_limit,
        "temp_directory": str(temp_dir),
        "threads": threads,
    }
    with duckdb.connect(str(warehouse), read_only=True, config=config) as con:
        con.execute("set TimeZone = 'UTC'")
        columns = [r[0] for r in con.execute(f"describe {TABLE}").fetchall()]
        listed = ", ".join(f'"{c}"' for c in columns)
        con.execute(f"create temp table full_rebuild as {sql.strip().rstrip(';')}")
        full_columns = [r[0] for r in con.execute("describe full_rebuild").fetchall()]
        if sorted(full_columns) != sorted(columns):
            raise RuntimeError(f"columns differ: {sorted(set(full_columns) ^ set(columns))}")
        con.execute(
            f"create temp table only_incremental as select {listed} from {TABLE} "
            f"except all select {listed} from full_rebuild"
        )
        con.execute(
            f"create temp table only_full as select {listed} from full_rebuild "
            f"except all select {listed} from {TABLE}"
        )
        key = ", ".join(KEY)

        def count(table: str) -> int:
            row = con.execute(f"select count(*) from {table}").fetchone()
            return int(row[0]) if row else 0

        examples = con.execute(
            f"select * from (select 'incremental' as side, {key} from only_incremental "
            f"union all select 'full', {key} from only_full) order by {key}, side limit 10"
        ).fetchall()
        return Result(
            incremental_rows=count(TABLE),
            full_rows=count("full_rebuild"),
            only_incremental=count("only_incremental"),
            only_full=count("only_full"),
            examples=examples,
        )


def main(
    argv: Sequence[str] | None = None,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    compiler: Callable[[Path, Path], str] = compile_full_refresh,
) -> int:
    parser = argparse.ArgumentParser(
        description="Check the incremental labels against a full rebuild."
    )
    parser.add_argument("--warehouse", type=Path, default=WAREHOUSE)
    parser.add_argument("--memory-limit", default="6GiB")
    parser.add_argument("--temp-dir", type=Path, help="spill directory (default: a temp dir)")
    parser.add_argument("--force", action="store_true", help="ignore the DAG schedule")
    args = parser.parse_args(argv)

    reason = None if args.force else too_close_to_run(clock())
    if reason:
        print(f"not run: {reason} (--force when the DAG is paused)")
        return 2
    with tempfile.TemporaryDirectory(prefix="check_labels_") as tmp:
        work = Path(tmp)
        sql = compiler(args.warehouse, work)
        temp_dir = args.temp_dir or work / "spill"
        temp_dir.mkdir(parents=True, exist_ok=True)
        try:
            result = compare(args.warehouse, sql, args.memory_limit, temp_dir)
        except Exception as error:
            if "lock" in str(error).lower():
                print(f"not run: the warehouse is busy ({error})")
                return 2
            raise
    print(
        f"{TABLE}: incremental {result.incremental_rows} rows, full rebuild "
        f"{result.full_rows}; only incremental {result.only_incremental}, "
        f"only full {result.only_full}"
    )
    for example in result.examples:
        print("  ", *example)
    if result.same:
        print("OK: the incremental labels equal a full rebuild")
        return 0
    print(
        "DIFFERENCES: rebuild between DAG runs with "
        f"dbt build --full-refresh --select {MODEL} (docs/features_and_labels.md)"
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
