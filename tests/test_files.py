"""write_atomic: a reader finds the old file or the whole new one, never a part."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from ingestion import files
from ingestion.batches import MANIFEST_NAME, complete_batches, write_manifest
from ingestion.files import temp_path, write_atomic


def test_writes_the_bytes_and_leaves_no_temp_file(tmp_path: Path) -> None:
    path = tmp_path / "state.json"
    write_atomic(path, b'{"a": 1}\n')
    write_atomic(path, b'{"a": 2}\n')  # over an existing file
    assert path.read_bytes() == b'{"a": 2}\n'
    assert sorted(p.name for p in tmp_path.iterdir()) == ["state.json"]


def test_a_failed_rename_keeps_the_old_file_and_removes_the_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "state.json"
    path.write_bytes(b"old")

    def crash(src: os.PathLike[str], dst: os.PathLike[str]) -> None:
        raise OSError("disk gone")

    monkeypatch.setattr(files.os, "replace", crash)
    with pytest.raises(OSError, match="disk gone"):
        write_atomic(path, b"new")
    assert path.read_bytes() == b"old"
    assert not temp_path(path).exists()


def test_a_manifest_that_failed_half_way_leaves_the_batch_incomplete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Written in place, a crash left a truncated manifest: the batch counted as complete
    and every later extract failed to parse it. Now there is no manifest, so no batch."""
    batch_dir = tmp_path / "20261210T120700Z"
    batch_dir.mkdir()

    def crash(src: os.PathLike[str], dst: os.PathLike[str]) -> None:
        raise OSError("killed")

    monkeypatch.setattr(files.os, "replace", crash)
    manifest = {"batch_id": batch_dir.name, "as_of_utc": "", "interval": "1h", "symbols": {}}
    with pytest.raises(OSError):
        write_manifest(batch_dir, manifest)  # type: ignore[arg-type]
    assert not (batch_dir / MANIFEST_NAME).exists()
    assert complete_batches(tmp_path) == []


def test_manifest_has_lf_line_ends(tmp_path: Path) -> None:
    manifest = {"batch_id": tmp_path.name, "as_of_utc": "", "interval": "1h", "symbols": {}}
    write_manifest(tmp_path, manifest)  # type: ignore[arg-type]
    assert b"\r\n" not in (tmp_path / MANIFEST_NAME).read_bytes()
