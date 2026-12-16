"""signals.outbox: what it prints and what it marks as read."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from signals import outbox


def add(path: Path, text: str, error: str | None = None, hours_ago: float = 0) -> None:
    at = datetime.now(UTC) - timedelta(hours=hours_ago)
    entry = {"at": at.isoformat(), "delivered": error is None, "error": error, "text": text}
    with path.open("ab") as out:
        out.write((json.dumps(entry, ensure_ascii=False) + "\n").encode())


def printed(capsys: pytest.CaptureFixture[str], path: Path, *args: str) -> str:
    assert outbox.main(["--outbox", str(path), *args]) == 0
    return capsys.readouterr().out


def test_each_message_is_printed_once_and_peek_does_not_count(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "outbox.jsonl"
    assert "0 messages, 0 in" in printed(capsys, path)
    add(path, "₿ BTC first\nline 2")
    assert "₿ BTC first\nline 2" in printed(capsys, path, "--peek")
    assert "₿ BTC first" in printed(capsys, path)
    add(path, "❌ second", error="Telegram is unreachable")
    out = printed(capsys, path)
    assert "first" not in out and "❌ second" in out
    assert "NOT DELIVERED: Telegram is unreachable" in out
    assert "0 messages, 2 in" in printed(capsys, path)


def test_a_line_still_being_written_waits_and_a_broken_one_is_shown(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "outbox.jsonl"
    path.write_bytes(b'not json\n{"at": "2026')
    out = printed(capsys, path)
    assert "unreadable line" in out and "1 messages, 1 in" in out
    path.write_bytes(b"not json\n")
    add(path, "whole now")
    assert "whole now" in printed(capsys, path)


def test_hours_prints_read_messages_again_and_keeps_the_mark(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "outbox.jsonl"
    add(path, "old", hours_ago=30)
    add(path, "recent", hours_ago=2)
    printed(capsys, path)
    add(path, "unread")
    out = printed(capsys, path, "--hours", "24")
    assert "old" not in out and "recent" in out and "unread" in out
    assert "unread" in printed(capsys, path)


def test_a_shorter_file_than_the_mark_is_read_from_the_start(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "outbox.jsonl"
    for text in ("a1", "a2"):
        add(path, text)
    printed(capsys, path)
    path.unlink()
    add(path, "b1")
    assert "b1" in printed(capsys, path)


def test_the_reader_and_the_sender_use_the_same_file() -> None:
    sender = outbox.PROJECT_ROOT / "dags" / "alerting" / "channels.py"
    parts = outbox.OUTBOX.relative_to(outbox.PROJECT_ROOT).parts
    assert " / ".join(f'"{p}"' for p in parts) in sender.read_text(encoding="utf-8")
