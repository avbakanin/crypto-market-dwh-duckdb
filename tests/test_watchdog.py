"""The DAG's watchdog (signals/watchdog.py): stale exports, stale BTC messages, the disk."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from signals import watchdog

NOW = datetime(2026, 12, 6, 12, 7, tzinfo=UTC)


def tree(tmp_path: Path, export: datetime, message: datetime, complete: bool = True) -> Path:
    marts, btc = tmp_path / "marts", tmp_path / "btc"
    run = marts / f"{export:%Y%m%dT%H%M%SZ}"
    run.mkdir(parents=True)
    if complete:
        (run / "_manifest.json").write_text("{}")
    newer_incomplete = marts / f"{NOW:%Y%m%dT%H%M%SZ}"  # a run still exporting: not counted
    newer_incomplete.mkdir()
    btc.mkdir()
    (btc / f"{message:%Y%m%dT%H%MZ}.txt").write_text("BTC", encoding="utf-8")
    (btc / "journal.jsonl").write_text("")  # other files are ignored
    return tmp_path


def run(tmp_path: Path, free: float = 100.0, state: dict | None = None) -> tuple[int, list[str]]:
    sent: list[str] = []
    state_file = tmp_path / "watchdog.json"
    if state is not None:
        state_file.write_text(json.dumps(state))
    original = watchdog.disk_free_gb
    watchdog.disk_free_gb = lambda path: free  # type: ignore[assignment]
    try:
        from signals import notify

        send = notify.send
        notify.send = sent.append  # type: ignore[assignment]
        try:
            code = watchdog.main(
                ["--marts-dir", str(tmp_path / "marts"), "--btc-dir", str(tmp_path / "btc"),
                 "--warehouse-dir", str(tmp_path), "--state", str(state_file)],
                clock=lambda: NOW,
            )  # fmt: skip
        finally:
            notify.send = send  # type: ignore[assignment]
    finally:
        watchdog.disk_free_gb = original  # type: ignore[assignment]
    return code, sent


def test_one_quiet_run_is_fine() -> None:
    found = watchdog.check(
        NOW, Path("/missing"), Path("/missing"), Path("."), free_gb=lambda p: 100.0
    )
    assert len(found.problems) == 2  # nothing at all is a problem
    assert found.disk_low is None


def test_fresh_outputs_pass(tmp_path: Path) -> None:
    root = tree(tmp_path, NOW - timedelta(hours=5, minutes=50), NOW - timedelta(hours=6))
    code, sent = run(root)
    assert code == 0 and sent == []


@pytest.mark.parametrize("which", ["export", "message"])
def test_two_runs_without_output_fail(tmp_path: Path, capsys, which: str) -> None:
    old, fresh = NOW - timedelta(hours=8, minutes=50), NOW - timedelta(hours=3)
    root = tree(tmp_path, old if which == "export" else fresh, old if which == "message" else fresh)
    code, _ = run(root)
    assert code == 1
    out = capsys.readouterr().out
    assert ("export of the marts is 8.8 h old" in out) == (which == "export")
    assert ("BTC message is of a decision 8.8 h old" in out) == (which == "message")


def test_an_export_without_its_manifest_does_not_count(tmp_path: Path) -> None:
    root = tree(tmp_path, NOW - timedelta(hours=1), NOW - timedelta(hours=1), complete=False)
    code, _ = run(root)
    assert code == 1


def test_low_disk_warns_once_and_clears_and_a_full_one_fails(tmp_path: Path) -> None:
    root = tree(tmp_path, NOW - timedelta(hours=1), NOW - timedelta(hours=1))
    code, sent = run(root, free=25.0)
    assert code == 0 and sent == [
        "⚠️ crypto_pipeline: disk of the warehouse: 25.0 GB free (< 30 GB)"
    ]
    code, sent = run(root, free=24.0)
    assert code == 0 and sent == []  # still low: no news
    code, sent = run(root, free=80.0)
    assert sent == ["✅ crypto_pipeline: disk of the warehouse has room again"]
    code, sent = run(root, free=8.0)
    assert code == 1
