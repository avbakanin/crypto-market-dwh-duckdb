"""Writing a file so that a crash never leaves half of it behind."""

from __future__ import annotations

import os
from pathlib import Path


def temp_path(path: Path) -> Path:
    """Where write_atomic stages path: hidden, next to it (a rename stays on one disk)."""
    return path.with_name(f".{path.name}.tmp")


def write_atomic(path: Path, data: bytes) -> None:
    """Write data to path so that a reader finds the old file (or none) or the whole new
    one, never a part: a temporary file next to it, flushed to disk, then renamed over it.

    A manifest marks a batch complete by existing (ingestion/batches.py): written in place,
    a crash half way left a truncated one that the loader took for a complete batch and
    every later extract of the dataset failed to parse. Bytes, not text: no CRLF on Windows.
    """
    tmp = temp_path(path)
    try:
        with tmp.open("wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
