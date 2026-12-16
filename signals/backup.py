"""Backup of what nothing can rebuild: data/signals, data/research and the landing zone of
the liquidation collector (data/raw/um_liquidations) to OneDrive.

    python -m signals.backup [--target DIR] [--no-telegram]

Run by the Windows task "crypto-market-dwh-duckdb signals backup" (daily, 02:30 UTC+1).
Per file, by how it is written:
- write-once (the chained logs, frozen models, run folders, screener texts): copied once
  and never overwritten; a live file that differs from its backup is reported and not
  copied, so the backup keeps the original the chain can be checked against;
- append-only (*.jsonl: registry, ledger, engine results, instruments): copied when the
  live file extends its backup (the backup is a prefix of it); a rewritten one is reported;
- derived and state files (DERIVED: rebuilt or rewritten by the runs): overwritten.
- raw batches (RAW_TREES: datasets no API can fetch again, as BTCUSDT's forced orders that
  btc_v3 is judged on): each complete batch (its _manifest.json written) once, as one zip;
  never compared again, since a batch is immutable.
A backed-up file missing from the live tree is reported (the backup keeps it). Copies go
through a temporary file and a rename. With no problem, monitor/backup.json records the run
(signals/monitor.py alerts when it is older than BACKUP_MAX_DAYS); with any, a Telegram
message and exit 1.

Until 2026-12-04 the task ran robocopy /XC /XN /XO: no file was ever overwritten, so the
append-only files stayed as first copied (registry.jsonl without the rules of 2026-12-03,
half the ledger) and a restore would have failed the candidates' log check (note 155).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TREES = ("signals", "research")  # under data/, each into the target folder of its name
RAW_TREES = ("raw/um_liquidations",)  # complete batches, one zip each
MANIFEST_NAME = "_manifest.json"
ONEDRIVE = Path(os.environ.get("OneDrive", str(Path.home() / "OneDrive")))
TARGET = ONEDRIVE / "Backups" / "crypto-market-dwh-duckdb"
DERIVED = frozenset(
    {
        "signals/candidates/status.json",
        "signals/monitor/status.json",
        "signals/monitor/state.json",
        "signals/monitor/backup.json",
        "signals/monitor/watchdog.json",
    }
)
RECORD = "signals/monitor/backup.json"
LOG_NAME = "backup.log"


@dataclass
class Result:
    copied: list[str] = field(default_factory=list)
    unchanged: int = 0
    problems: list[str] = field(default_factory=list)


def files(root: Path) -> dict[str, Path]:
    """Files under root by their path relative to it; temporary files left out."""
    if not root.is_dir():
        return {}
    return {
        p.relative_to(root).as_posix(): p
        for p in root.rglob("*")
        if p.is_file() and not (p.name.startswith(".") and p.name.endswith(".tmp"))
    }


def copy(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp")
    tmp.write_bytes(source.read_bytes())
    os.replace(tmp, target)


def zip_batch(batch: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp")
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(p for p in batch.rglob("*") if p.is_file()):
            archive.write(path, path.relative_to(batch).as_posix())
    os.replace(tmp, target)


def backup_raw(data_dir: Path, target: Path, result: Result) -> None:
    for tree in RAW_TREES:
        live_root, kept_root = data_dir / tree, target / tree
        live = (
            {d.name: d for d in live_root.iterdir() if (d / MANIFEST_NAME).is_file()}
            if live_root.is_dir()
            else {}
        )
        kept = {p.stem for p in kept_root.glob("*.zip")} if kept_root.is_dir() else set()
        for name, batch in sorted(live.items()):
            if name in kept:
                result.unchanged += 1
                continue
            zip_batch(batch, kept_root / f"{name}.zip")
            result.copied.append(f"{tree}/{name}.zip")
        for name in sorted(kept - set(live)):
            result.problems.append(f"{tree}/{name}: in the backup, missing from data/")


def backup(data_dir: Path, target: Path) -> Result:
    result = Result()
    backup_raw(data_dir, target, result)
    for tree in TREES:
        live, kept = files(data_dir / tree), files(target / tree)
        for rel, source in sorted(live.items()):
            key, destination = f"{tree}/{rel}", target / tree / rel
            body = source.read_bytes()
            if rel not in kept:
                copy(source, destination)
                result.copied.append(key)
                continue
            old = kept[rel].read_bytes()
            if body == old:
                result.unchanged += 1
            elif key in DERIVED or (rel.endswith(".jsonl") and body.startswith(old)):
                copy(source, destination)
                result.copied.append(key)
            elif rel.endswith(".jsonl"):
                result.problems.append(f"{key}: append-only file rewritten, backup kept")
            else:
                result.problems.append(f"{key}: write-once file changed, backup kept")
        for rel in sorted(set(kept) - set(live)):
            result.problems.append(f"{tree}/{rel}: in the backup, missing from data/")
    return result


def utc_now() -> datetime:
    return datetime.now(UTC)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Back up what nothing can rebuild.")
    parser.add_argument("--data-dir", type=Path, default=PROJECT_ROOT / "data")
    parser.add_argument("--target", type=Path, default=TARGET)
    parser.add_argument("--no-telegram", action="store_true")
    args = parser.parse_args(argv)
    now = utc_now()
    result = backup(args.data_dir, args.target)
    summary = (
        f"{now:%Y-%m-%d %H:%M} UTC: {len(result.copied)} copied, {result.unchanged} unchanged, "
        f"{len(result.problems)} problems"
    )
    lines = [summary, *(f"  copied {k}" for k in result.copied)]
    lines += [f"  PROBLEM {p}" for p in result.problems]
    args.target.mkdir(parents=True, exist_ok=True)
    with (args.target / LOG_NAME).open("a", encoding="utf-8", newline="\n") as log:
        log.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    if result.problems:
        if not args.no_telegram:
            from dotenv import load_dotenv

            from signals import notify

            load_dotenv(PROJECT_ROOT / ".env")
            notify.send(
                "💾 BACKUP - files kept as they were, look before the next run\n"
                + "\n".join(f"• {p}" for p in result.problems)
            )
        return 1
    record = args.data_dir / RECORD
    record.parent.mkdir(parents=True, exist_ok=True)
    body = {"at": now.isoformat(), "copied": len(result.copied), "unchanged": result.unchanged}
    record.write_bytes((json.dumps(body) + "\n").encode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
