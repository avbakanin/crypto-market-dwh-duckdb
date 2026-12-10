"""The DAG's watchdog: what goes silent without failing a task.

Run from repo root (the DAG's watchdog task, next to the extracts, every run):
    python -m signals.watchdog [--no-telegram]

A run whose extracts find nothing new skips everything downstream (load, freshness, build,
export, the messages) and still succeeds, so it still pings healthchecks; and the BTC
message skips a stale decision without a word. This task looks at what the previous runs
left behind and fails (exit 1: the task failure alert, and no heartbeat for the run) when:
- the newest complete export of the marts (data/marts/<id>/_manifest.json) is older than
  STALE_HOURS: two runs in a row built nothing;
- the newest BTC message (data/signals/btc/<T>.txt) is of a decision older than STALE_HOURS;
- the warehouse's disk has less than DISK_FAIL_GB free.
Below DISK_WARN_GB free it only sends a ⚠️, once when it starts and once when it clears
(data/signals/monitor/watchdog.json). It reads files only, never the warehouse: it may run
while another task writes it.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingestion.files import write_atomic

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MARTS_DIR = PROJECT_ROOT / "data" / "marts"
BTC_DIR = PROJECT_ROOT / "data" / "signals" / "btc"
WAREHOUSE_DIR = PROJECT_ROOT / "warehouse"
STATE = PROJECT_ROOT / "data" / "signals" / "monitor" / "watchdog.json"
STALE_HOURS = 7  # runs every 3 hours: one run without output is not yet news, two are
DISK_FAIL_GB = 10
DISK_WARN_GB = 30
MANIFEST_NAME = "_manifest.json"
EXPORT_FORMAT = "%Y%m%dT%H%M%SZ"
BTC_FORMAT = "%Y%m%dT%H%MZ"


@dataclass
class Findings:
    problems: list[str] = field(default_factory=list)  # fail the task
    disk_low: str | None = None  # a warning, sent on change
    notes: list[str] = field(default_factory=list)


def newest(directory: Path, fmt: str, suffix: str = "", complete: bool = False) -> datetime | None:
    """The newest timestamp among the names of `directory` (files ending in `suffix`, or
    directories holding a manifest when `complete`)."""
    if not directory.is_dir():
        return None
    found = []
    for path in directory.iterdir():
        if complete and not (path / MANIFEST_NAME).is_file():
            continue
        name = path.name.removesuffix(suffix) if suffix else path.name
        if suffix and not path.name.endswith(suffix):
            continue
        try:
            found.append(datetime.strptime(name, fmt).replace(tzinfo=UTC))
        except ValueError:
            continue
    return max(found, default=None)


def age_text(hours: float) -> str:
    return f"{hours:.1f} h"


def check(
    now: datetime,
    marts_dir: Path,
    btc_dir: Path,
    warehouse_dir: Path,
    free_gb: Callable[[Path], float] | None = None,
) -> Findings:
    found = Findings()
    limit = timedelta(hours=STALE_HOURS)
    export = newest(marts_dir, EXPORT_FORMAT, complete=True)
    if export is None:
        found.problems.append(f"no complete export of the marts in {marts_dir}")
    else:
        age = (now - export).total_seconds() / 3600
        found.notes.append(f"newest export {export:%Y-%m-%d %H:%M} UTC, {age_text(age)} old")
        if now - export > limit:
            found.problems.append(
                f"the newest export of the marts is {age_text(age)} old (> {STALE_HOURS} h): "
                "runs build nothing (extracts find nothing new, or the load skips)"
            )
    message = newest(btc_dir, BTC_FORMAT, suffix=".txt")
    if message is None:
        found.problems.append(f"no BTC message in {btc_dir}")
    else:
        age = (now - message).total_seconds() / 3600
        found.notes.append(f"newest BTC message of {message:%Y-%m-%d %H:%M} UTC")
        if now - message > limit:
            found.problems.append(
                f"the newest BTC message is of a decision {age_text(age)} old "
                f"(> {STALE_HOURS} h): BTC's 3-hourly data stopped, or the message skips"
            )
    measure = free_gb or disk_free_gb
    free = measure(warehouse_dir)
    found.notes.append(f"disk {free:.0f} GB free")
    if free < DISK_FAIL_GB:
        found.problems.append(f"disk of the warehouse: {free:.1f} GB free (< {DISK_FAIL_GB} GB)")
    elif free < DISK_WARN_GB:
        found.disk_low = f"disk of the warehouse: {free:.1f} GB free (< {DISK_WARN_GB} GB)"
    return found


def disk_free_gb(path: Path) -> float:
    return shutil.disk_usage(path).free / 1e9


def disk_message(found: Findings, state: dict) -> tuple[str | None, dict]:
    """The ⚠️ when the disk turns low, the ✅ when it is fine again, and the next state."""
    was = bool(state.get("disk_low"))
    if found.disk_low and not was:
        return f"⚠️ crypto_pipeline: {found.disk_low}", {"disk_low": True}
    if not found.disk_low and was:
        return "✅ crypto_pipeline: disk of the warehouse has room again", {"disk_low": False}
    return None, state


def utc_now() -> datetime:
    return datetime.now(UTC)


def main(argv: Sequence[str] | None = None, clock: Callable[[], datetime] = utc_now) -> int:
    parser = argparse.ArgumentParser(description="Check what goes silent without failing.")
    parser.add_argument("--marts-dir", type=Path, default=MARTS_DIR)
    parser.add_argument("--btc-dir", type=Path, default=BTC_DIR)
    parser.add_argument("--warehouse-dir", type=Path, default=WAREHOUSE_DIR)
    parser.add_argument("--state", type=Path, default=STATE)
    parser.add_argument("--no-telegram", action="store_true")
    args = parser.parse_args(argv)
    found = check(clock(), args.marts_dir, args.btc_dir, args.warehouse_dir)
    for note in found.notes:
        print(note)
    state = json.loads(args.state.read_text(encoding="utf-8")) if args.state.is_file() else {}
    text, next_state = disk_message(found, state)
    if text is not None:
        print(text)
        if not args.no_telegram:
            from signals import notify

            notify.send(text)
    if next_state != state:
        args.state.parent.mkdir(parents=True, exist_ok=True)
        write_atomic(args.state, (json.dumps(next_state) + "\n").encode())
    for problem in found.problems:
        print(f"PROBLEM: {problem}")
    return 1 if found.problems else 0


if __name__ == "__main__":
    sys.exit(main())
