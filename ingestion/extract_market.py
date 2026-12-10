"""Extract market-regime series from free public sources (grammar v2 of the hypothesis
engine, docs/hypothesis_engine.md).

Run from repo root: python -m ingestion.extract_market [--nothing-new-exit-code N]

Three landing zones, each with its own watermark (the newest record per file):
- deribit_dvol_1d/<batch>/{BTC,ETH}.json: Deribit's DVOL index daily candles as received,
  [start_ms, open, high, low, close], from its launch (2021-03-24). A candle is written
  once it has closed (start + 1 day <= the as-of moment): the close is the value at the
  next midnight UTC.
- defillama_stablecoins_1d/<batch>/ALL.json: DefiLlama's daily stablecoin circulation
  ({"date": seconds, "totalCirculatingUSD": {peg: usd}, ...}) as received. The endpoint
  serves the whole history; only days after the watermark that have ended are written
  (the newest point is today's, still moving).
- fred_daily/<batch>/{VIXCLS,DGS10,SP500,DGS2,DFEDTARU}.json: FRED observations from the
  public CSV (no key), {"observation_date", "value"} as text (empty on market holidays).
  From the day after the watermark; FRED revises none of these series. DGS2 (the 2-year
  yield's move on a release day) and DFEDTARU (the fed funds target's upper limit, in force
  from the day after a decision) are the outcomes of the macro events (docs/events.md).
- coinmetrics_btc_1d/<batch>/BTC.json: CoinMetrics Community API daily on-chain metrics of
  BTC (no key; COINMETRICS_METRICS), one record per day as received, the "-status" fields
  ("flash" when first published, "reviewed" later) included. A day is published about
  01:00-03:30 UTC of the next day (source note 164), so the 00:07 run of D has D-2. A day
  is written only once every requested metric has a value; the first day without one stops
  the batch (it and later days wait for the next run). The history before the first batch
  is CoinMetrics' revised values, not what was known then (exchange flows and supply move
  when addresses are attributed later, source note 164); point in time from the first
  batch on.
A record is extracted once (the first value seen): what the pipeline knew, as it knew it.
One as-of moment for all.
"""

from __future__ import annotations

import csv
import io
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import requests

from ingestion.batches import BatchWriter, high_water_marks
from ingestion.extract_cli import exit_code, extract_each, parse_extract_args
from ingestion.settings import LANDING_ZONE_DIR

DAY_MS = 86_400_000
DVOL_DIR = LANDING_ZONE_DIR / "deribit_dvol_1d"
STABLECOINS_DIR = LANDING_ZONE_DIR / "defillama_stablecoins_1d"
FRED_DIR = LANDING_ZONE_DIR / "fred_daily"
COINMETRICS_DIR = LANDING_ZONE_DIR / "coinmetrics_btc_1d"

DVOL_URL = "https://www.deribit.com/api/v2/public/get_volatility_index_data"
DVOL_CURRENCIES = ("BTC", "ETH")
DVOL_START_MS = 1_616_544_000_000  # 2021-03-24, the index's first day
STABLECOINS_URL = "https://stablecoins.llama.fi/stablecoincharts/all"
STABLECOINS_FILE = "ALL"
FRED_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
FRED_SERIES = ("VIXCLS", "DGS10", "SP500", "DGS2", "DFEDTARU")
FRED_START = date(2015, 1, 1)
COINMETRICS_URL = "https://community-api.coinmetrics.io/v4/timeseries/asset-metrics"
COINMETRICS_FILE = "BTC"
COINMETRICS_START = date(2013, 1, 1)  # a year of history before the 365-day windows of 2014
COINMETRICS_METRICS = (
    "PriceUSD",  # reference rate at 00:00 UTC of the next day
    "CapMrktCurUSD",
    "CapMVRVCur",  # market cap / realized cap: realized price = PriceUSD / CapMVRVCur
    "SplyCur",
    "AdrActCnt",
    "HashRate",
    "FlowInExNtv",  # BTC sent to exchanges that day
    "FlowOutExNtv",
    "SplyExNtv",  # BTC held by exchanges at the day's end
)

TIMEOUT_S = 30
MAX_RETRIES = 5
BACKOFF_BASE_S = 1.0
RETRY_STATUS_CODES = {429, 500, 502, 503, 504}


class SourceError(RuntimeError):
    """A non-retryable HTTP error, or retries exhausted."""


@dataclass
class HttpClient:
    """GET with retries on 429/5xx and network errors (the Binance clients' policy)."""

    session: requests.Session
    sleep: Callable[[float], None] = time.sleep

    def get(self, url: str, params: dict[str, Any] | None = None) -> requests.Response:
        for attempt in range(1, MAX_RETRIES + 1):
            last = attempt == MAX_RETRIES
            try:
                response = self.session.get(url, params=params, timeout=TIMEOUT_S)
            except (requests.ConnectionError, requests.Timeout):
                if last:
                    raise
                self.sleep(BACKOFF_BASE_S * 2 ** (attempt - 1))
                continue
            if response.ok:
                return response
            if response.status_code in RETRY_STATUS_CODES and not last:
                self.sleep(BACKOFF_BASE_S * 2 ** (attempt - 1))
                continue
            raise SourceError(f"HTTP {response.status_code} on {url}: {response.text[:300]}")
        raise AssertionError("unreachable")

    def json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        return self.get(url, params).json()

    def text(self, url: str, params: dict[str, Any] | None = None) -> str:
        return self.get(url, params).text


def stats(times_ms: list[int]) -> dict[str, int]:
    """Manifest stats of a file: rows, duplicate keys and the newest record time."""
    return {
        "rows": len(times_ms),
        "duplicates": len(times_ms) - len(set(times_ms)),
        "last_ms": max(times_ms),
    }


def day_ms(day: str) -> int:
    return int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp() * 1000)


def dvol_candles(client: HttpClient, currency: str, start_ms: int, now_ms: int) -> list[list]:
    """Closed daily candles from start_ms on. The endpoint pages backwards: its
    `continuation` is the end of the next (older) page."""
    by_start: dict[int, list] = {}
    end_ms = now_ms
    while True:
        params = {
            "currency": currency,
            "start_timestamp": start_ms,
            "end_timestamp": end_ms,
            "resolution": "1D",
        }
        result = client.json(DVOL_URL, params)["result"]
        for candle in result["data"]:
            by_start.setdefault(int(candle[0]), candle)
        continuation = result.get("continuation")
        if continuation is None or int(continuation) >= end_ms or int(continuation) < start_ms:
            break
        end_ms = int(continuation)
    return [by_start[t] for t in sorted(by_start) if t >= start_ms and t + DAY_MS <= now_ms]


def extract_dvol(client: HttpClient, now_ms: int, output_dir: Path = DVOL_DIR) -> Path | None:
    marks = high_water_marks(output_dir)
    writer = BatchWriter(output_dir, now_ms, "1d")
    for currency in DVOL_CURRENCIES:
        start = marks[currency] + DAY_MS if currency in marks else DVOL_START_MS
        candles = dvol_candles(client, currency, start, now_ms)
        print(f"DVOL {currency}: {len(candles)} new days")
        if candles:
            writer.add(currency, candles, stats([int(c[0]) for c in candles]))
    return writer.finish()


def extract_stablecoins(
    client: HttpClient, now_ms: int, output_dir: Path = STABLECOINS_DIR
) -> Path | None:
    mark = high_water_marks(output_dir).get(STABLECOINS_FILE, -1)
    points = client.json(STABLECOINS_URL)
    new = [
        p
        for p in points
        if int(p["date"]) * 1000 > mark and int(p["date"]) * 1000 + DAY_MS <= now_ms
    ]
    print(f"Stablecoins: {len(new)} new days")
    writer = BatchWriter(output_dir, now_ms, "1d")
    if new:
        writer.add(STABLECOINS_FILE, new, stats([int(p["date"]) * 1000 for p in new]))
    return writer.finish()


def fred_observations(client: HttpClient, series: str, start: date, today: date) -> list[dict]:
    """Observations dated start .. yesterday, as text."""
    text = client.text(FRED_URL, {"id": series, "cosd": start.isoformat()})
    reader = csv.reader(io.StringIO(text))
    header = next(reader)
    if header != ["observation_date", series]:
        raise SourceError(f"FRED {series}: unexpected header {header}")
    rows = [
        {"observation_date": day, "value": value}
        for day, value, *_ in reader
        if start.isoformat() <= day < today.isoformat()
    ]
    return rows


def extract_fred(client: HttpClient, now_ms: int, output_dir: Path = FRED_DIR) -> Path | None:
    marks = high_water_marks(output_dir)
    today = datetime.fromtimestamp(now_ms / 1000, tz=UTC).date()
    writer = BatchWriter(output_dir, now_ms, "1d")
    for series in FRED_SERIES:
        start = (
            datetime.fromtimestamp(marks[series] / 1000, tz=UTC).date() + timedelta(days=1)
            if series in marks
            else FRED_START
        )
        rows = fred_observations(client, series, start, today)
        print(f"FRED {series}: {len(rows)} new observations")
        if rows:
            writer.add(series, rows, stats([day_ms(r["observation_date"]) for r in rows]))
    return writer.finish()


def coinmetrics_days(client: HttpClient, start: date) -> list[dict]:
    """Records of every published day from start on (following next_page_url), oldest
    first, cut before the first day missing a metric."""
    params: dict[str, Any] | None = {
        "assets": "btc",
        "metrics": ",".join(COINMETRICS_METRICS),
        "frequency": "1d",
        "start_time": start.isoformat(),
        "page_size": 10_000,
        "paging_from": "start",
    }
    url, rows = COINMETRICS_URL, []
    while True:
        page = client.json(url, params)
        rows += page.get("data", [])
        url, params = page.get("next_page_url"), None
        if not url:
            break
    complete = []
    for row in sorted(rows, key=lambda r: r["time"]):
        if any(row.get(m) in (None, "") for m in COINMETRICS_METRICS):
            break
        complete.append(row)
    return complete


def coinmetrics_ms(row: dict) -> int:
    return day_ms(row["time"][:10])


def extract_coinmetrics(
    client: HttpClient, now_ms: int, output_dir: Path = COINMETRICS_DIR
) -> Path | None:
    mark = high_water_marks(output_dir).get(COINMETRICS_FILE)
    start = (
        datetime.fromtimestamp(mark / 1000, tz=UTC).date() + timedelta(days=1)
        if mark is not None
        else COINMETRICS_START
    )
    rows = [
        r
        for r in coinmetrics_days(client, start)
        if coinmetrics_ms(r) >= day_ms(start.isoformat()) and coinmetrics_ms(r) + DAY_MS <= now_ms
    ]
    print(f"CoinMetrics: {len(rows)} new days")
    writer = BatchWriter(output_dir, now_ms, "1d")
    if rows:
        writer.add(COINMETRICS_FILE, rows, stats([coinmetrics_ms(r) for r in rows]))
    return writer.finish()


def extract_all(client: HttpClient, now_ms: int) -> list[Path]:
    """Every source; one that fails does not stop the others (extract_cli.extract_each)."""
    return extract_each(
        [
            ("DVOL", lambda: extract_dvol(client, now_ms)),
            ("Stablecoins", lambda: extract_stablecoins(client, now_ms)),
            ("FRED", lambda: extract_fred(client, now_ms)),
            ("CoinMetrics", lambda: extract_coinmetrics(client, now_ms)),
        ]
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_extract_args(
        "Extract market-regime series (DVOL, stablecoins, FRED, CoinMetrics).", argv
    )
    now_ms = int(time.time() * 1000)
    # requests' own User-Agent: FRED holds a request with another one (even a browser's)
    # until it times out (source note 148).
    with requests.Session() as session:
        written = extract_all(HttpClient(session), now_ms)
    return exit_code(written[0] if written else None, args.nothing_new_exit_code)


if __name__ == "__main__":
    sys.exit(main())
