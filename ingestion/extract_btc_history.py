"""One-off backfill of BTC's hourly history before the perpetual archive (docs/btc_track.md).

Run from repo root: python -m ingestion.extract_btc_history [--nothing-new-exit-code N]

Two landing zones, each a fixed range that overlaps the next source by at least a year
(the overlap is checked in dbt and gives the splice factor of int_btc__price_1h):
- btc_spot_klines_1h/<batch>/BTCUSDT.json: Binance spot BTCUSDT hourly candles from
  data.binance.vision, the monthly files 2017-08 .. 2020-12, checksummed, records keyed by
  the archive's columns (as archive_spot_klines_1d).
- bitstamp_btcusd_1h/<batch>/BTCUSD.json: Bitstamp BTC/USD hourly OHLC from its public API
  (no key), 2015-01-01 .. 2018-12-31, records as received ({"timestamp": seconds, ...}).
A dataset resumes after its watermark and writes nothing once it reaches the range's end.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import requests

from ingestion.batches import BatchWriter, high_water_marks
from ingestion.binance_archive import (
    KLINE_COLUMNS,
    SPOT_ROOT,
    ArchiveClient,
    ArchiveDataset,
    ArchiveError,
    ArchiveFile,
    ArchiveSource,
    fetch_file,
)
from ingestion.extract_cli import exit_code, parse_extract_args
from ingestion.extract_market import HttpClient, SourceError
from ingestion.settings import LANDING_ZONE_DIR

HOUR_MS = 3_600_000
SPOT_SYMBOL = "BTCUSDT"
SPOT_MONTHS = ("2017-08", "2020-12")  # first and last monthly file, inclusive
SPOT_KLINES_1H = ArchiveDataset(
    name="btc_spot_klines_1h",
    path="klines/{symbol}/1h",
    stem="{symbol}-1h",
    columns=KLINE_COLUMNS,
    time_column="open_time",
    first_day=date(2017, 8, 17),
    has_monthly=True,
    has_daily=False,
    step_ms=HOUR_MS,
    root=SPOT_ROOT,
)

BITSTAMP_DIR = LANDING_ZONE_DIR / "bitstamp_btcusd_1h"
BITSTAMP_FILE = "BTCUSD"
BITSTAMP_URL = "https://www.bitstamp.net/api/v2/ohlc/btcusd/"
BITSTAMP_START_S = 1_420_070_400  # 2015-01-01 00:00 UTC, first hour
BITSTAMP_END_S = 1_546_300_800  # 2019-01-01 00:00 UTC, exclusive
BITSTAMP_PAGE = 1000  # the endpoint's maximum


def months(first: str, last: str) -> list[str]:
    """YYYY-MM from first to last, inclusive."""
    year, month = int(first[:4]), int(first[5:7])
    out: list[str] = []
    while f"{year:04d}-{month:02d}" <= last:
        out.append(f"{year:04d}-{month:02d}")
        year, month = year + month // 12, month % 12 + 1
    return out


def month_start_ms(period: str) -> int:
    start = datetime(int(period[:4]), int(period[5:7]), 1, tzinfo=UTC)
    return int(start.timestamp()) * 1000


def extract_spot(
    source: ArchiveSource, as_of_ms: int, output_dir: Path | None = None
) -> Path | None:
    """The monthly files after the watermark's month; a missing one fails (the range is
    fixed and published)."""
    dataset = SPOT_KLINES_1H
    mark = high_water_marks(output_dir or dataset.output_dir).get(SPOT_SYMBOL, -1)
    wanted = [p for p in months(*SPOT_MONTHS) if month_start_ms(p) > mark]
    files: list[ArchiveFile] = []
    for period in wanted:
        found = fetch_file(source, dataset, SPOT_SYMBOL, period)
        if found is None:
            raise ArchiveError(f"{dataset.key(SPOT_SYMBOL, period)} is not in the archive")
        files.append(found)
    print(f"Spot {SPOT_SYMBOL} 1h: {len(files)} monthly files")
    if not files:
        return None
    # Imported here: extract_archive imports load_raw, which imports datasets, which
    # imports this module for its landing zones.
    from ingestion.extract_archive import symbol_stats

    writer = BatchWriter(output_dir or dataset.output_dir, as_of_ms, "1h")
    records = [r for f in files for r in f.records]
    sources = {f.file_name: f.sha256 for f in files}
    writer.add(SPOT_SYMBOL, records, symbol_stats(dataset, files), sources)
    return writer.finish()


def bitstamp_candles(client: Any, start_s: int, end_s: int) -> list[dict[str, str]]:
    """Hourly candles in [start_s, end_s), paging forward from start. Hours with no trade
    are absent from the endpoint (counted as gaps in the manifest)."""
    by_time: dict[int, dict[str, str]] = {}
    cursor = start_s
    while cursor < end_s:
        params = {"step": 3600, "limit": BITSTAMP_PAGE, "start": cursor}
        page = client.json(BITSTAMP_URL, params)["data"]["ohlc"]
        inside = [c for c in page if cursor <= int(c["timestamp"]) < end_s]
        for candle in inside:
            by_time.setdefault(int(candle["timestamp"]), candle)
        newest = max((int(c["timestamp"]) for c in page), default=cursor - 3600)
        if newest < cursor:  # nothing at or after the cursor: the range is exhausted
            break
        cursor = newest + 3600
    return [by_time[t] for t in sorted(by_time)]


def bitstamp_stats(times_s: list[int]) -> dict[str, int]:
    unique = sorted(set(times_s))
    return {
        "rows": len(times_s),
        "duplicates": len(times_s) - len(unique),
        "first_ms": unique[0] * 1000,
        "last_ms": unique[-1] * 1000,
        "gaps": sum(1 for a, b in zip(unique, unique[1:], strict=False) if b - a != 3600),
    }


def extract_bitstamp(client: Any, as_of_ms: int, output_dir: Path = BITSTAMP_DIR) -> Path | None:
    mark = high_water_marks(output_dir).get(BITSTAMP_FILE)
    start = mark // 1000 + 3600 if mark is not None else BITSTAMP_START_S
    candles = bitstamp_candles(client, start, BITSTAMP_END_S) if start < BITSTAMP_END_S else []
    print(f"Bitstamp BTC/USD 1h: {len(candles)} hours")
    if not candles:
        return None
    for candle in candles:
        if float(candle["close"]) <= 0:
            raise SourceError(f"Bitstamp candle without a price: {candle}")
    writer = BatchWriter(output_dir, as_of_ms, "1h")
    writer.add(BITSTAMP_FILE, candles, bitstamp_stats([int(c["timestamp"]) for c in candles]))
    return writer.finish()


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_extract_args("Backfill BTC's hourly history (Binance spot, Bitstamp).", argv)
    as_of_ms = int(time.time() * 1000)
    with ArchiveClient() as archive:
        spot = extract_spot(archive, as_of_ms)
    with requests.Session() as session:
        bitstamp = extract_bitstamp(HttpClient(session), as_of_ms)
    written = spot or bitstamp
    return exit_code(written, args.nothing_new_exit_code)


if __name__ == "__main__":
    sys.exit(main())
