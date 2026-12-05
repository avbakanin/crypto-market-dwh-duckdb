"""Every dbt source table that inherits a freshness check can compute it."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

SOURCE_FILES = sorted(
    (Path(__file__).resolve().parents[1] / "dbt" / "models").glob("**/_*sources.yml")
)


def tables() -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    found = []
    for path in SOURCE_FILES:
        for source in yaml.safe_load(path.read_text(encoding="utf-8"))["sources"]:
            for table in source.get("tables", []):
                found.append((f"{source['name']}.{table['name']}", source, table))
    return found


@pytest.mark.parametrize(("name", "source", "table"), tables(), ids=[t[0] for t in tables()])
def test_a_checked_table_has_a_loaded_at_field(
    name: str, source: dict[str, Any], table: dict[str, Any]
) -> None:
    # DuckDB has no metadata-based freshness: without a loaded_at_field, "dbt source
    # freshness" errors (the B1 backfill's table did, 2026-12-05).
    own, inherited = table.get("config") or {}, source.get("config") or {}
    freshness = own["freshness"] if "freshness" in own else inherited.get("freshness")
    if freshness:
        assert own.get("loaded_at_field") or inherited.get("loaded_at_field"), name
