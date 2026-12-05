"""extract_btc_history: fixed ranges, watermarks, paging, checksummed spot files."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from ingestion import extract_btc_history as eb
from ingestion.batches import read_manifest
from ingestion.binance_archive import ArchiveError
from tests.test_archive import FakeArchive, kline_row, ms

AS_OF = ms("2026-12-05T12:00:00")


class FakeBitstamp:
    """Hourly candles from START to END (exclusive) without `missing`; pages of `page`."""

    def __init__(self, end_s: int, missing: set[int] | None = None, page: int = 5) -> None:
        self.hours = [
            t for t in range(eb.BITSTAMP_START_S, end_s, 3600) if t not in (missing or set())
        ]
        self.page = page
        self.calls: list[dict[str, Any]] = []

    def json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        assert url == eb.BITSTAMP_URL and params is not None and params["step"] == 3600
        self.calls.append(params)
        page = [t for t in self.hours if t >= params["start"]][: self.page]
        ohlc = [
            {
                "timestamp": str(t),
                "open": "1",
                "high": "2",
                "low": "0.5",
                "close": "1.5",
                "volume": "3",
            }
            for t in page
        ]
        return {"data": {"pair": "BTC/USD", "ohlc": ohlc}}


def records(batch: Path, name: str) -> list:
    return json.loads((batch / f"{name}.json").read_text(encoding="utf-8"))


def test_bitstamp_pages_forward_to_the_end_and_counts_gaps(tmp_path: Path, monkeypatch) -> None:
    start = eb.BITSTAMP_START_S
    monkeypatch.setattr(eb, "BITSTAMP_END_S", start + 12 * 3600)
    fake = FakeBitstamp(start + 20 * 3600, missing={start + 3 * 3600})
    batch = eb.extract_bitstamp(fake, AS_OF, tmp_path)
    assert batch is not None
    got = [int(c["timestamp"]) for c in records(batch, eb.BITSTAMP_FILE)]
    assert got == [start + h * 3600 for h in range(12) if h != 3]  # nothing past the end
    stats = read_manifest(batch)["symbols"][eb.BITSTAMP_FILE]
    assert stats == {
        "rows": 11, "duplicates": 0, "first_ms": start * 1000,
        "last_ms": (start + 11 * 3600) * 1000, "gaps": 1,
    }  # fmt: skip


def test_bitstamp_resumes_after_its_watermark_and_stops_at_the_end(
    tmp_path: Path, monkeypatch
) -> None:
    start = eb.BITSTAMP_START_S
    monkeypatch.setattr(eb, "BITSTAMP_END_S", start + 6 * 3600)
    first = eb.extract_bitstamp(FakeBitstamp(start + 4 * 3600), AS_OF, tmp_path)
    assert first is not None
    fake = FakeBitstamp(start + 10 * 3600)
    second = eb.extract_bitstamp(fake, AS_OF + 1000, tmp_path)
    assert second is not None
    assert [int(c["timestamp"]) for c in records(second, eb.BITSTAMP_FILE)] == [
        start + 4 * 3600,
        start + 5 * 3600,
    ]
    assert fake.calls[0]["start"] == start + 4 * 3600
    done = FakeBitstamp(start + 10 * 3600)
    assert eb.extract_bitstamp(done, AS_OF + 2000, tmp_path) is None
    assert done.calls == []  # the range is complete: no request


def test_bitstamp_refuses_a_candle_without_a_price(tmp_path: Path, monkeypatch) -> None:
    start = eb.BITSTAMP_START_S
    monkeypatch.setattr(eb, "BITSTAMP_END_S", start + 2 * 3600)
    fake = FakeBitstamp(start + 2 * 3600)
    original = fake.json

    def zero_close(url: str, params: dict[str, Any] | None = None) -> Any:
        body = original(url, params)
        body["data"]["ohlc"][0]["close"] = "0"
        return body

    fake.json = zero_close  # type: ignore[method-assign]
    with pytest.raises(eb.SourceError, match="without a price"):
        eb.extract_bitstamp(fake, AS_OF, tmp_path)
    assert not any(tmp_path.iterdir())


def test_spot_writes_the_monthly_files_once(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(eb, "SPOT_MONTHS", ("2017-08", "2017-09"))
    archive = FakeArchive()
    for period in ("2017-08", "2017-09"):
        start = ms(f"{period}-17T00:00:00" if period == "2017-08" else f"{period}-01T00:00:00")
        rows = [kline_row(start + h * 3_600_000) for h in range(3)]
        archive.put(eb.SPOT_KLINES_1H, eb.SPOT_SYMBOL, period, rows, header=False)
    batch = eb.extract_spot(archive, AS_OF, tmp_path)
    assert batch is not None
    manifest = read_manifest(batch)
    assert manifest["symbols"][eb.SPOT_SYMBOL]["rows"] == 6
    assert sorted(manifest.get("sources", {})[eb.SPOT_SYMBOL]) == [
        "BTCUSDT-1h-2017-08.zip",
        "BTCUSDT-1h-2017-09.zip",
    ]
    assert records(batch, eb.SPOT_SYMBOL)[0]["open_time"] == str(ms("2017-08-17T00:00:00"))
    assert "data/spot/monthly/klines/BTCUSDT/1h/BTCUSDT-1h-2017-08.zip" in archive.requests
    assert eb.extract_spot(archive, AS_OF + 1000, tmp_path) is None  # past the watermark


def test_spot_fails_on_a_missing_month(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(eb, "SPOT_MONTHS", ("2017-08", "2017-09"))
    archive = FakeArchive()
    archive.put(eb.SPOT_KLINES_1H, eb.SPOT_SYMBOL, "2017-08", [kline_row(ms("2017-08-17"))])
    with pytest.raises(ArchiveError, match="2017-09"):
        eb.extract_spot(archive, AS_OF, tmp_path)
    assert not any(tmp_path.iterdir())


def test_months_cross_the_year() -> None:
    assert eb.months("2017-11", "2018-02") == ["2017-11", "2017-12", "2018-01", "2018-02"]
    assert len(eb.months(*eb.SPOT_MONTHS)) == 41
