"""signals.backup: write-once, append-only and derived files, and what it reports."""

from __future__ import annotations

import json
from pathlib import Path

from signals import backup, watchdog


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(text.encode())


def tree(data: Path) -> None:
    write(data / "signals/log/2026-12-01.json", "day 1\n")
    write(data / "signals/candidates/registry.jsonl", '{"rule": 1}\n')
    write(data / "signals/candidates/status.json", '{"as_of": "2026-12-01"}\n')
    write(data / "research/hypothesis_log.jsonl", '{"name": "a"}\n')


def run(data: Path, target: Path) -> int:
    return backup.main(["--data-dir", str(data), "--target", str(target), "--no-telegram"])


def test_first_run_copies_everything_and_records_itself(tmp_path: Path) -> None:
    data, target = tmp_path / "data", tmp_path / "backup"
    tree(data)
    assert run(data, target) == 0
    assert (target / "signals/log/2026-12-01.json").read_bytes() == b"day 1\n"
    assert (target / "research/hypothesis_log.jsonl").is_file()
    record = json.loads((data / backup.RECORD).read_bytes())
    assert record["copied"] == 4 and record["unchanged"] == 0
    assert run(data, target) == 0  # the record itself is derived: copied, then unchanged
    assert run(data, target) == 0
    assert json.loads((data / backup.RECORD).read_bytes())["copied"] == 1  # the record
    assert not list(target.rglob(".*.tmp"))


def test_appended_and_derived_files_are_updated(tmp_path: Path) -> None:
    data, target = tmp_path / "data", tmp_path / "backup"
    tree(data)
    run(data, target)
    write(data / "signals/candidates/registry.jsonl", '{"rule": 1}\n{"rule": 2}\n')
    write(data / "signals/candidates/status.json", '{"as_of": "2026-12-02"}\n')
    assert run(data, target) == 0
    kept = target / "signals/candidates"
    assert (kept / "registry.jsonl").read_bytes() == b'{"rule": 1}\n{"rule": 2}\n'
    assert (kept / "status.json").read_bytes() == b'{"as_of": "2026-12-02"}\n'


def test_every_state_file_the_runs_rewrite_is_overwritten(tmp_path: Path) -> None:
    data, target = tmp_path / "data", tmp_path / "backup"
    keys = [
        "signals/candidates/status.json",
        "signals/monitor/status.json",
        "signals/monitor/state.json",
        watchdog.STATE.relative_to(backup.PROJECT_ROOT / "data").as_posix(),
    ]
    for key in keys:
        write(data / key, '{"state": 1}\n')
    assert run(data, target) == 0
    for key in keys:
        write(data / key, '{"state": 2}\n')
    assert run(data, target) == 0
    for key in keys:
        assert (target / key).read_bytes() == b'{"state": 2}\n'


def test_changed_write_once_rewritten_append_only_and_deleted_files_are_kept(
    tmp_path: Path,
) -> None:
    data, target = tmp_path / "data", tmp_path / "backup"
    tree(data)
    run(data, target)
    record = (data / backup.RECORD).read_bytes()
    write(data / "signals/log/2026-12-01.json", "day 1, edited\n")
    write(data / "research/hypothesis_log.jsonl", '{"name": "b"}\n')
    (data / "signals/candidates/registry.jsonl").unlink()
    assert run(data, target) == 1
    assert (target / "signals/log/2026-12-01.json").read_bytes() == b"day 1\n"
    assert (target / "research/hypothesis_log.jsonl").read_bytes() == b'{"name": "a"}\n'
    assert (target / "signals/candidates/registry.jsonl").is_file()
    assert (data / backup.RECORD).read_bytes() == record  # a run with problems records nothing
    log = (target / backup.LOG_NAME).read_text(encoding="utf-8")
    assert "PROBLEM signals/log/2026-12-01.json: write-once file changed" in log
    assert "PROBLEM research/hypothesis_log.jsonl: append-only file rewritten" in log
    assert "PROBLEM signals/candidates/registry.jsonl: in the backup, missing" in log


def test_a_training_panel_is_backed_up_once_and_never_overwritten(tmp_path: Path) -> None:
    data, target = tmp_path / "data", tmp_path / "backup"
    tree(data)
    panel = data / "signals/models/lgbm_h14_2027-01-01_train.parquet"
    panel.parent.mkdir(parents=True)
    panel.write_bytes(b"PAR1 rows PAR1")
    assert run(data, target) == 0
    kept = target / "signals/models/lgbm_h14_2027-01-01_train.parquet"
    assert kept.read_bytes() == b"PAR1 rows PAR1"
    panel.write_bytes(b"PAR1 other rows PAR1")
    assert run(data, target) == 1
    assert kept.read_bytes() == b"PAR1 rows PAR1"
    log = (target / backup.LOG_NAME).read_text(encoding="utf-8")
    assert "lgbm_h14_2027-01-01_train.parquet: write-once file changed" in log


def test_complete_liquidation_batches_are_zipped_once(tmp_path: Path) -> None:
    import zipfile

    data, target = tmp_path / "data", tmp_path / "backup"
    tree(data)
    done = data / "raw/um_liquidations/20261128T130000Z"
    write(done / "BTCUSDT.json", '[{"o": 1}]')
    write(done / "_manifest.json", "{}")
    write(data / "raw/um_liquidations/20261128T140000Z/BTCUSDT.json", "[]")  # still writing
    assert run(data, target) == 0
    kept = target / "raw/um_liquidations/20261128T130000Z.zip"
    with zipfile.ZipFile(kept) as archive:
        assert sorted(archive.namelist()) == ["BTCUSDT.json", "_manifest.json"]
        assert archive.read("BTCUSDT.json") == b'[{"o": 1}]'
    assert not (target / "raw/um_liquidations/20261128T140000Z.zip").exists()
    stamp = kept.stat().st_mtime_ns
    assert run(data, target) == 0
    assert kept.stat().st_mtime_ns == stamp  # never rewritten
    import shutil

    shutil.rmtree(done)
    assert run(data, target) == 1  # a batch gone from the landing zone is reported
    assert kept.is_file()
