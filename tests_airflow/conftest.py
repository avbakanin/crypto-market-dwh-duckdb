"""Airflow puts its DAGs folder on sys.path; do the same so that the DAGs (and the tests)
can import the shared code in dags/alerting."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))


@pytest.fixture(autouse=True)
def outbox(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """No test writes to the live copy of the messages."""
    from alerting import channels

    path = tmp_path / "telegram" / "outbox.jsonl"
    monkeypatch.setattr(channels, "OUTBOX", path)
    return path
