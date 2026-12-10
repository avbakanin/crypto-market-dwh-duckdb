"""Command line shared by the extracts and the loader: how a run with nothing new ends.

Nothing new -> no batch written (an extract, see batches.py) or none loaded (the loader).
By default that is a success (exit 0) for a person at a terminal. An orchestrator can ask
for its own exit code instead: the Airflow DAG passes 99, which BashOperator reports as a
skipped task, so the tasks after it do not run and nothing is rebuilt for no new data.
"""

from __future__ import annotations

import argparse
import traceback
from collections.abc import Callable, Sequence
from pathlib import Path

NOTHING_NEW_OPTION = "--nothing-new-exit-code"


def add_nothing_new_option(parser: argparse.ArgumentParser, what: str) -> None:
    parser.add_argument(
        NOTHING_NEW_OPTION,
        type=int,
        default=0,
        metavar="N",
        help=f"exit code when nothing is new and {what} (default 0)",
    )


def check_nothing_new_option(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Refuse a code the OS cannot return (it keeps only the low byte): exit 2, before work."""
    if not 0 <= args.nothing_new_exit_code <= 255:
        parser.error(f"{NOTHING_NEW_OPTION} must be between 0 and 255")


def parse_extract_args(description: str, argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=description)
    add_nothing_new_option(parser, "no batch is written")
    args = parser.parse_args(argv)
    check_nothing_new_option(parser, args)
    return args


def exit_code(batch_dir: Path | None, nothing_new_exit_code: int) -> int:
    """0 when the run wrote a batch, otherwise the code asked for 'nothing new'."""
    return 0 if batch_dir is not None else nothing_new_exit_code


def extract_each(steps: Sequence[tuple[str, Callable[[], Path | None]]]) -> list[Path]:
    """Run each source's extract and return the batches written. One that fails is reported
    and left for the next run; the others still write theirs.

    For the free sources whose lateness only warns (extract_market, extract_events): dbt
    source freshness and its late-source alert report one that stays down. A failed task
    would instead hold back load_raw, and with it the whole run: the build, the day's
    decisions and the BTC message, for an outage of DefiLlama. Binance's extracts still fail:
    a decision on a part of D-1 is worse than none.
    """
    written: list[Path] = []
    for name, step in steps:
        try:
            batch = step()
        except Exception:  # noqa: BLE001 - any failure of one source: report, go on
            print(f"WARNING: {name} failed, left for the next run\n{traceback.format_exc()}")
            continue
        if batch is not None:
            written.append(batch)
    return written
