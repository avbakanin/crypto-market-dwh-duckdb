"""Extract the US macro release calendar and its outcomes from the FRED API (docs/events.md).

Run from repo root: python -m ingestion.extract_events [--nothing-new-exit-code N]
Needs FRED_API_KEY (free, fred.stlouisfed.org -> My Account -> API Keys) in the
environment or .env; the key never reaches a log line or an error message.

Two landing zones:
- fred_vintages/<batch>/{CPIAUCNS,CPILFENS,PAYEMS}.json: ALFRED observations by real-time
  period, {"date", "realtime_start", "value"} as text: each row is a value of a month as
  published from realtime_start on. A row is written once, when its realtime_start is past
  the watermark (the newest realtime_start extracted): new vintages append, old ones never
  change. realtime_end is dropped: it changes when the next vintage comes. Every run asks
  for the whole history from REALTIME_START (a later realtime_start in the request would
  come back as the start of rows published before it). The first release of a month - a
  month's first realtime_start - is the release day: FRED's own release dates also list
  days without a new month (seasonal factor revisions, benchmark previews).
- fred_release_dates/<batch>/{CPI,NFP}.json: the release dates of Consumer Price Index
  (release 10) and Employment Situation (release 50) from REALTIME_START, the scheduled
  ones included, as received ({"release_id", "date"}). A snapshot of a schedule: a batch is
  written when a list differs from the newest batch's (a moved or a cancelled release).
"""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import requests

from ingestion.batches import BatchWriter, complete_batches, high_water_marks
from ingestion.extract_cli import exit_code, extract_each, parse_extract_args
from ingestion.extract_market import HttpClient, SourceError, day_ms
from ingestion.settings import LANDING_ZONE_DIR

API_URL = "https://api.stlouisfed.org/fred/"
KEY_VAR = "FRED_API_KEY"
VINTAGES_DIR = LANDING_ZONE_DIR / "fred_vintages"
RELEASE_DATES_DIR = LANDING_ZONE_DIR / "fred_release_dates"

# CPI all items and core, not seasonally adjusted (BLS does not revise them: the year-on-year
# rate of a release is final); total nonfarm payrolls, revised for two months and yearly.
VINTAGE_SERIES = ("CPIAUCNS", "CPILFENS", "PAYEMS")
RELEASES = {"CPI": 10, "NFP": 50}
# The events start in 2020 (hourly prices from 2020-01-01); a year-on-year rate needs the
# month 12 back, a payrolls change the month before.
OBSERVATION_START = date(2018, 1, 1)
REALTIME_START = date(2019, 11, 1)
OPEN_END = "9999-12-31"
MAX_ROWS = 100_000  # the API's page limit: one page holds the whole history


class FredApi:
    """GET of the FRED API with the key, through the retrying client. Errors carry the
    endpoint, never the query string with the key."""

    def __init__(self, client: HttpClient, key: str) -> None:
        if not key:
            raise SourceError(f"{KEY_VAR} is not set (.env or the environment)")
        self.client = client
        self.key = key

    def get(self, endpoint: str, **params: Any) -> Any:
        query = {**params, "api_key": self.key, "file_type": "json"}
        try:
            return self.client.json(API_URL + endpoint, query)
        except SourceError as error:
            raise SourceError(str(error).replace(self.key, "***")) from None
        except requests.RequestException as error:  # its message holds the full URL
            raise SourceError(f"{type(error).__name__} on FRED {endpoint}") from None


def vintages(api: FredApi, series: str) -> list[dict[str, str]]:
    body = api.get(
        "series/observations",
        series_id=series,
        observation_start=OBSERVATION_START.isoformat(),
        realtime_start=REALTIME_START.isoformat(),
        realtime_end=OPEN_END,
        output_type=1,
        limit=MAX_ROWS,
    )
    rows = body["observations"]
    if len(rows) >= MAX_ROWS:
        raise SourceError(f"FRED {series}: {len(rows)} rows, more than one page")
    return [
        {"date": r["date"], "realtime_start": r["realtime_start"], "value": r["value"]}
        for r in rows
    ]


def vintage_stats(rows: list[dict[str, str]]) -> dict[str, int]:
    keys = [(r["date"], r["realtime_start"]) for r in rows]
    return {
        "rows": len(rows),
        "duplicates": len(keys) - len(set(keys)),
        "last_ms": max(day_ms(r["realtime_start"]) for r in rows),
    }


def extract_vintages(api: FredApi, now_ms: int, output_dir: Path = VINTAGES_DIR) -> Path | None:
    marks = high_water_marks(output_dir)
    writer = BatchWriter(output_dir, now_ms, "vintage")
    for series in VINTAGE_SERIES:
        mark = marks.get(series, -1)
        new = [r for r in vintages(api, series) if day_ms(r["realtime_start"]) > mark]
        print(f"FRED {series}: {len(new)} new vintage rows")
        if new:
            writer.add(series, new, vintage_stats(new))
    return writer.finish()


def release_dates(api: FredApi, release_id: int) -> list[dict[str, Any]]:
    body = api.get(
        "release/dates",
        release_id=release_id,
        realtime_start=REALTIME_START.isoformat(),
        realtime_end=OPEN_END,
        include_release_dates_with_no_data="true",
        sort_order="asc",
        limit=10_000,
    )
    return body["release_dates"]


def latest_snapshot(root: Path, name: str) -> list[dict[str, Any]] | None:
    for batch in reversed(complete_batches(root)):
        path = batch / f"{name}.json"
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    return None


def extract_release_dates(
    api: FredApi, now_ms: int, output_dir: Path = RELEASE_DATES_DIR
) -> Path | None:
    """A batch with every release's list when one of them differs from its newest copy."""
    lists = {name: release_dates(api, rid) for name, rid in RELEASES.items()}
    changed = [name for name, rows in lists.items() if rows != latest_snapshot(output_dir, name)]
    if not changed:
        print("Release dates: unchanged")
        return None
    writer = BatchWriter(output_dir, now_ms, "schedule")
    for name, rows in lists.items():
        days = [r["date"] for r in rows]
        stats = {
            "rows": len(rows),
            "duplicates": len(days) - len(set(days)),
            "last_ms": max(day_ms(d) for d in days),
        }
        writer.add(name, rows, stats)
    print(f"Release dates: {', '.join(changed)} changed: new batch")
    return writer.finish()


def extract_all(api: FredApi, now_ms: int) -> list[Path]:
    """Both lists; one that fails does not stop the other (extract_cli.extract_each)."""
    return extract_each(
        [
            ("Vintages", lambda: extract_vintages(api, now_ms)),
            ("Release dates", lambda: extract_release_dates(api, now_ms)),
        ]
    )


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_extract_args("Extract the US macro release calendar (FRED API).", argv)
    now_ms = int(time.time() * 1000)
    print(f"As of {datetime.fromtimestamp(now_ms / 1000, tz=UTC):%Y-%m-%d %H:%M} UTC")
    # requests' own User-Agent, as for the FRED CSV (source note 148).
    with requests.Session() as session:
        api = FredApi(HttpClient(session), os.environ.get(KEY_VAR, ""))
        written = extract_all(api, now_ms)
    return exit_code(written[0] if written else None, args.nothing_new_exit_code)


if __name__ == "__main__":
    sys.exit(main())
