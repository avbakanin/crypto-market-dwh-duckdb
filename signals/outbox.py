"""The Telegram messages sent since the last look.

Run from repo root, on the host:
    python -m signals.outbox [--hours H] [--peek]

Every sender goes through send_telegram (dags/alerting/channels.py), which keeps a copy of
each text in data/telegram/outbox.jsonl. This prints the ones not printed before and moves
the mark (data/telegram/read.json); --peek leaves the mark, --hours prints the last H hours
instead, read or not. healthchecks.io sends its own messages: they are not here.
"""

from __future__ import annotations

import argparse
import io
import json
import sys
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingestion.files import write_atomic

PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUTBOX = PROJECT_ROOT / "data" / "telegram" / "outbox.jsonl"
MARK_NAME = "read.json"


def complete_lines(path: Path) -> list[bytes]:
    """Lines of the file; the last one only when its end is written."""
    if not path.is_file():
        return []
    return path.read_bytes().split(b"\n")[:-1]


def show(line: bytes) -> str:
    try:
        entry = json.loads(line)
        at = datetime.fromisoformat(entry["at"]).astimezone(UTC)
        text = entry["text"]
    except (ValueError, KeyError, TypeError):
        return f"=== unreadable line: {line[:200]!r}"
    head = f"=== {at:%Y-%m-%d %H:%M} UTC ({at + timedelta(hours=1):%H:%M} UTC+1)"
    if not entry.get("delivered"):
        head += f" NOT DELIVERED: {entry.get('error')}"
    return f"{head}\n{text}"


def sent_after(line: bytes, start: datetime) -> bool:
    try:
        return datetime.fromisoformat(json.loads(line)["at"]) >= start
    except (ValueError, KeyError, TypeError):
        return True  # unreadable: show it


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Print the Telegram messages not seen yet.")
    parser.add_argument("--outbox", type=Path, default=OUTBOX)
    parser.add_argument("--hours", type=float, help="the last H hours, read or not")
    parser.add_argument("--peek", action="store_true", help="do not mark them as read")
    args = parser.parse_args(argv)
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(encoding="utf-8")  # emoji on a Windows console
    lines = complete_lines(args.outbox)
    mark = args.outbox.with_name(MARK_NAME)
    if args.hours is not None:
        start = datetime.now(UTC) - timedelta(hours=args.hours)
        chosen = [line for line in lines if sent_after(line, start)]
    else:
        seen = json.loads(mark.read_bytes())["lines"] if mark.is_file() else 0
        chosen = lines[seen:] if seen <= len(lines) else lines  # a new file: all of it
    for line in chosen:
        print(show(line) + "\n")
    print(f"{len(chosen)} messages, {len(lines)} in the outbox")
    if args.hours is None and not args.peek and lines:
        write_atomic(mark, (json.dumps({"lines": len(lines)}) + "\n").encode())
    return 0


if __name__ == "__main__":
    sys.exit(main())
