"""Tests for extract_market: closed days only, watermarks, DVOL paging, FRED text."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
import requests

from ingestion import extract_market as em
from ingestion.batches import read_manifest

DAY = em.DAY_MS
START = em.DVOL_START_MS
NOW = START + 10 * DAY + 3_600_000  # 01:00 on the 11th day: 10 closed candles


class FakeSources:
    """Deribit pages of at most `page` candles, newest first; DefiLlama; FRED CSV."""

    def __init__(self, page: int = 4, fred_rows: dict[str, list[tuple[str, str]]] | None = None):
        self.page = page
        self.calls: list[tuple[str, dict]] = []
        self.fred_rows = fred_rows or {
            s: [("2021-03-24", "20.1"), ("2021-03-25", ""), ("2021-04-03", "19.0")]
            for s in em.FRED_SERIES
        }

    def candles(self, currency: str) -> list[list]:
        base = 60.0 if currency == "BTC" else 80.0
        # Today's candle is served too (still open), as the API does.
        return [[START + k * DAY, base, base + 1, base - 1, base + k] for k in range(11)]

    def json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        params = params or {}
        self.calls.append((url, params))
        if url == em.DVOL_URL:
            inside = [
                c
                for c in self.candles(params["currency"])
                if params["start_timestamp"] <= c[0] <= params["end_timestamp"]
            ]
            page = inside[-self.page :]
            more = len(inside) > self.page
            return {"result": {"data": page, "continuation": page[0][0] - 1 if more else None}}
        if url == em.STABLECOINS_URL:
            return [
                {"date": str((START + k * DAY) // 1000), "totalCirculatingUSD": {"peggedUSD": k}}
                for k in range(11)
            ]
        raise AssertionError(url)

    def text(self, url: str, params: dict[str, Any] | None = None) -> str:
        assert url == em.FRED_URL and params is not None
        self.calls.append((url, params))
        series = params["id"]
        lines = [f"observation_date,{series}"] + [
            f"{d},{v}" for d, v in self.fred_rows[series] if d >= params["cosd"]
        ]
        return "\n".join(lines) + "\n"


def records(batch: Path, name: str) -> list:
    return json.loads((batch / f"{name}.json").read_text(encoding="utf-8"))


def test_dvol_writes_closed_candles_across_pages(tmp_path: Path) -> None:
    batch = em.extract_dvol(FakeSources(page=4), NOW, tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    btc = records(batch, "BTC")
    assert [c[0] for c in btc] == [START + k * DAY for k in range(10)]  # not today's
    manifest = read_manifest(batch)
    assert manifest["symbols"]["ETH"] == {"rows": 10, "duplicates": 0, "last_ms": START + 9 * DAY}


def test_dvol_continues_from_the_watermark(tmp_path: Path) -> None:
    sources = FakeSources(page=100)
    em.extract_dvol(sources, NOW, tmp_path)  # type: ignore[arg-type]
    assert em.extract_dvol(sources, NOW + 1000, tmp_path) is None  # type: ignore[arg-type]
    batch = em.extract_dvol(sources, NOW + DAY, tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    assert [c[0] for c in records(batch, "BTC")] == [START + 10 * DAY]
    assert sources.calls[-1][1]["start_timestamp"] == START + 10 * DAY


def test_stablecoins_skip_today_and_known_days(tmp_path: Path) -> None:
    sources = FakeSources()
    batch = em.extract_stablecoins(sources, NOW, tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    assert len(records(batch, em.STABLECOINS_FILE)) == 10
    assert em.extract_stablecoins(sources, NOW + 1000, tmp_path) is None  # type: ignore[arg-type]
    later = em.extract_stablecoins(sources, NOW + DAY, tmp_path)  # type: ignore[arg-type]
    assert later is not None
    assert [p["date"] for p in records(later, em.STABLECOINS_FILE)] == [
        str((START + 10 * DAY) // 1000)
    ]


def test_fred_keeps_text_and_holidays_and_resumes_after_the_watermark(tmp_path: Path) -> None:
    sources = FakeSources()
    now = em.day_ms("2021-04-03") + 3_600_000  # the 3rd itself is today: not yet
    batch = em.extract_fred(sources, now, tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    assert records(batch, "VIXCLS") == [
        {"observation_date": "2021-03-24", "value": "20.1"},
        {"observation_date": "2021-03-25", "value": ""},
    ]
    assert sources.calls[0][1]["cosd"] == em.FRED_START.isoformat()
    later = em.extract_fred(sources, now + DAY, tmp_path)  # type: ignore[arg-type]
    assert later is not None
    assert records(later, "DGS10") == [{"observation_date": "2021-04-03", "value": "19.0"}]
    assert sources.calls[-1][1]["cosd"] == "2021-03-26"


def test_fred_refuses_an_unexpected_header(tmp_path: Path) -> None:
    class Renamed(FakeSources):
        def text(self, url: str, params: dict[str, Any] | None = None) -> str:
            return "DATE,VALUE\n2021-03-24,1\n"

    with pytest.raises(em.SourceError):
        em.extract_fred(Renamed(), NOW, tmp_path)  # type: ignore[arg-type]


class FakeResponse:
    def __init__(self, status: int) -> None:
        self.status_code = status
        self.ok = status == 200
        self.text = "body"


class FakeSession:
    def __init__(self, statuses: list[int | Exception]) -> None:
        self.statuses = statuses

    def get(self, url: str, params: Any = None, timeout: float = 0) -> FakeResponse:
        status = self.statuses.pop(0)
        if isinstance(status, Exception):
            raise status
        return FakeResponse(status)


def test_client_retries_transient_errors_only() -> None:
    session = FakeSession([requests.ConnectionError(), 503, 200])
    client = em.HttpClient(session, sleep=lambda _: None)  # type: ignore[arg-type]
    assert client.get("u").status_code == 200
    with pytest.raises(em.SourceError):
        em.HttpClient(FakeSession([404]), sleep=lambda _: None).get("u")  # type: ignore[arg-type]


class FakeCoinMetrics:
    """CoinMetrics pages of `page` days from 2013-01-01; `missing` days lack HashRate."""

    def __init__(self, days: int, page: int = 3, missing: tuple[int, ...] = ()) -> None:
        self.days, self.page, self.missing = days, page, missing
        self.calls: list[tuple[str, dict | None]] = []

    def row(self, k: int) -> dict:
        day = em.COINMETRICS_START.toordinal() + k
        time_ = f"{date.fromordinal(day).isoformat()}T00:00:00.000000000Z"
        row = {"asset": "btc", "time": time_, **{m: str(k + 1) for m in em.COINMETRICS_METRICS}}
        row["FlowInExNtv-status"] = "flash"
        if k in self.missing:
            del row["HashRate"]
        return row

    def json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        self.calls.append((url, params))
        if url == em.COINMETRICS_URL:
            assert params is not None
            first = date.fromisoformat(params["start_time"]).toordinal()
            offset = first - em.COINMETRICS_START.toordinal()
        else:  # a next_page_url: "next:<offset>"
            offset = int(url.split(":")[1])
        rows = [self.row(k) for k in range(offset, min(offset + self.page, self.days))]
        more = offset + self.page < self.days
        return {"data": rows, **({"next_page_url": f"next:{offset + self.page}"} if more else {})}


def cm_now(days: int) -> int:
    """01:00 UTC of the day after the last published one."""
    return em.day_ms((em.COINMETRICS_START + timedelta(days=days)).isoformat()) + 3_600_000


def test_coinmetrics_follows_pages_and_resumes_after_the_watermark(tmp_path: Path) -> None:
    source = FakeCoinMetrics(days=7, page=3)
    batch = em.extract_coinmetrics(source, cm_now(7), tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    rows = records(batch, em.COINMETRICS_FILE)
    assert [r["time"][:10] for r in rows][0] == "2013-01-01" and len(rows) == 7
    assert rows[0]["FlowInExNtv-status"] == "flash"  # kept as received
    assert read_manifest(batch)["symbols"]["BTC"]["last_ms"] == em.day_ms("2013-01-07")
    first_params = source.calls[0][1]
    assert first_params is not None and first_params["metrics"] == ",".join(em.COINMETRICS_METRICS)
    assert em.extract_coinmetrics(source, cm_now(7) + 1000, tmp_path) is None  # type: ignore[arg-type]
    source.days = 8
    later = em.extract_coinmetrics(source, cm_now(8), tmp_path)  # type: ignore[arg-type]
    assert later is not None
    assert [r["time"][:10] for r in records(later, em.COINMETRICS_FILE)] == ["2013-01-08"]
    last_params = source.calls[-1][1]
    assert last_params is not None and last_params["start_time"] == "2013-01-08"


def test_coinmetrics_stops_at_the_first_day_missing_a_metric(tmp_path: Path) -> None:
    source = FakeCoinMetrics(days=6, page=10, missing=(3,))
    batch = em.extract_coinmetrics(source, cm_now(6), tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    assert len(records(batch, em.COINMETRICS_FILE)) == 3  # day 3 and later wait
    source.missing = ()
    later = em.extract_coinmetrics(source, cm_now(6) + 1000, tmp_path)  # type: ignore[arg-type]
    assert later is not None
    assert [r["time"][:10] for r in records(later, em.COINMETRICS_FILE)] == [
        "2013-01-04", "2013-01-05", "2013-01-06"
    ]  # fmt: skip


def test_coinmetrics_skips_a_day_that_has_not_ended(tmp_path: Path) -> None:
    source = FakeCoinMetrics(days=3)
    batch = em.extract_coinmetrics(source, cm_now(2), tmp_path)  # type: ignore[arg-type]
    assert batch is not None
    assert len(records(batch, em.COINMETRICS_FILE)) == 2


def test_file_names_pass_the_loaders_symbol_check() -> None:
    # load_raw refuses a file whose name is not a SYMBOL_PATTERN (a lower-case "btc" failed
    # the first CoinMetrics load).
    from ingestion.load_raw import check_symbol

    for name in (*em.DVOL_CURRENCIES, em.STABLECOINS_FILE, *em.FRED_SERIES, em.COINMETRICS_FILE):
        assert check_symbol(name) == name
