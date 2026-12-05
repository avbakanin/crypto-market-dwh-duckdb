"""Tests for extract_events: append-only vintages, schedule snapshots on change, the key."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import requests

from ingestion import extract_events as ee
from ingestion.batches import read_manifest
from ingestion.extract_market import SourceError, day_ms

KEY = "0123456789abcdef0123456789abcdef"
NOW = day_ms("2026-12-05")


class FakeClient:
    """The FRED API: vintages per series, release dates per release; records the calls."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.vintages: dict[str, list[dict[str, str]]] = {
            s: [
                {
                    "realtime_start": "2019-11-01",
                    "realtime_end": "2026-01-10",
                    "date": "2019-10-01",
                    "value": "100",
                },
                {
                    "realtime_start": "2026-01-11",
                    "realtime_end": "9999-12-31",
                    "date": "2019-10-01",
                    "value": "101",
                },
                {
                    "realtime_start": "2026-01-11",
                    "realtime_end": "9999-12-31",
                    "date": "2025-12-01",
                    "value": ".",
                },
            ]
            for s in ee.VINTAGE_SERIES
        }
        self.dates: dict[int, list[str]] = {10: ["2026-01-13", "2026-02-11"], 50: ["2026-01-09"]}

    def json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        assert params is not None and params["api_key"] == KEY
        self.calls.append((url, params))
        if url == ee.API_URL + "series/observations":
            assert params["realtime_start"] == "2019-11-01"  # always the whole history
            return {"observations": self.vintages[params["series_id"]]}
        if url == ee.API_URL + "release/dates":
            rid = params["release_id"]
            return {"release_dates": [{"release_id": rid, "date": d} for d in self.dates[rid]]}
        raise AssertionError(url)


def read(batch: Path, name: str) -> list[dict[str, Any]]:
    return json.loads((batch / f"{name}.json").read_text(encoding="utf-8"))


def test_vintages_append_only_new_realtime_starts(tmp_path: Path) -> None:
    client = FakeClient()
    api = ee.FredApi(client, KEY)  # type: ignore[arg-type]
    first = ee.extract_vintages(api, NOW, tmp_path)
    assert first is not None
    rows = read(first, "PAYEMS")
    assert len(rows) == 3 and set(rows[0]) == {"date", "realtime_start", "value"}
    assert rows[2]["value"] == "."  # as received; staging drops it
    stats = read_manifest(first)["symbols"]["PAYEMS"]
    assert stats == {"rows": 3, "duplicates": 0, "last_ms": day_ms("2026-01-11")}

    assert ee.extract_vintages(api, NOW + 1000, tmp_path) is None  # nothing past the mark
    client.vintages["PAYEMS"].append(
        {
            "realtime_start": "2026-02-06",
            "realtime_end": "9999-12-31",
            "date": "2026-01-01",
            "value": "160000",
        }
    )
    second = ee.extract_vintages(api, NOW + 2000, tmp_path)
    assert second is not None
    assert read(second, "PAYEMS") == [
        {"date": "2026-01-01", "realtime_start": "2026-02-06", "value": "160000"}
    ]
    assert set(read_manifest(second)["symbols"]) == {"PAYEMS"}


def test_release_dates_written_only_when_a_list_changes(tmp_path: Path) -> None:
    client = FakeClient()
    api = ee.FredApi(client, KEY)  # type: ignore[arg-type]
    first = ee.extract_release_dates(api, NOW, tmp_path)
    assert first is not None
    assert read(first, "CPI") == [
        {"release_id": 10, "date": "2026-01-13"},
        {"release_id": 10, "date": "2026-02-11"},
    ]
    assert read_manifest(first)["symbols"]["CPI"]["last_ms"] == day_ms("2026-02-11")
    assert ee.extract_release_dates(api, NOW + 1000, tmp_path) is None
    client.dates[50] = ["2026-01-16"]  # a release moved
    second = ee.extract_release_dates(api, NOW + 2000, tmp_path)
    assert second is not None
    assert set(read_manifest(second)["symbols"]) == {"CPI", "NFP"}  # whole snapshot
    assert read(second, "NFP") == [{"release_id": 50, "date": "2026-01-16"}]


def test_missing_key_is_refused() -> None:
    with pytest.raises(SourceError, match="FRED_API_KEY"):
        ee.FredApi(FakeClient(), "")  # type: ignore[arg-type]


class FailingClient:
    def __init__(self, error: Exception) -> None:
        self.error = error

    def json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        raise self.error


@pytest.mark.parametrize(
    "error",
    [
        SourceError(f"HTTP 400 on x: Bad Request. api_key={KEY}"),
        requests.ConnectionError(f"Max retries exceeded with url: /fred?api_key={KEY}"),
    ],
)
def test_errors_never_carry_the_key(error: Exception) -> None:
    api = ee.FredApi(FailingClient(error), KEY)  # type: ignore[arg-type]
    with pytest.raises(SourceError) as caught:
        api.get("release/dates", release_id=10)
    assert KEY not in str(caught.value)
    assert caught.value.__cause__ is None and caught.value.__suppress_context__
