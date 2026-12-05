# Event calendar: macro releases, option expiries and what followed them

Context for the trader, not a signal: which scheduled events are today and tomorrow, and how
BTC and ETH behaved around the same events since 2020. The morning Telegram message carries
an `📅 EVENTS` block on such days, the dashboard has an **Events** tab, and the MCP server
an `events` tool. None of it feeds the models or the hypothesis engine.

## Events

| Type | Time | Source | Outcome |
|---|---|---|---|
| `FOMC` rate decision | statement, 14:00 New York (18:00/19:00 UTC); the 2020 emergency cuts at their own times | seed `config/fomc_meetings.csv` from federalreserve.gov (the Fed publishes a year ahead) | change of the target's upper limit (`DFEDTARU`, in force the day after): hike / cut / hold |
| `CPI` | 08:30 New York (12:30/13:30 UTC) | FRED API: the first vintage of a new month of `CPIAUCNS`; the schedule of release 10 | year-on-year CPI and core CPI, not seasonally adjusted (never revised) |
| `NFP` (Employment Situation) | 08:30 New York | FRED API: the first vintage of a new month of `PAYEMS`; the schedule of release 50 | payrolls change of the month, both months as that release published them |
| `OPEX` (Deribit expiry) | last Friday of the month, 08:00 UTC | generated | quarterly (Mar/Jun/Sep/Dec) or monthly |

**Surprise.** A consensus forecast is not free, so the market's own reaction stands in for
it: the 2-year Treasury yield's move over the release day (`DGS2` of the first day on or
after the event against the day before; the yield is taken at ~15:30 New York, after both
release times). `yields_up` / `yields_down` = at least 5 bp (dbt var `event_yield_move_bp`),
else `flat`.

**Why the first vintage.** FRED's release dates also list days without a new month
(seasonal factor revisions in February, the payrolls benchmark preview), and the values of a
month change later (payrolls are revised twice and yearly). ALFRED keeps every vintage: a
release is the day a month first appeared, and its outcome uses the values in force on that
day. Scheduled dates come from the newest schedule snapshot; a date 3 days past without a
new month is dropped (moved, cancelled, or a revision day). The 2025 shutdown shows in the
data as is: no October 2025 CPI (so October 2026's year-on-year rate is `n/a`), two months
in the December 2025 releases.

## Reaction

`fct_market_event_windows`, per event and contract (BTCUSDT, ETHUSDT perpetuals, hourly
candles):

- anchor = the start of the event's hour; an 08:30 release's window opens 30 minutes before
  it (hourly data);
- returns from the anchor's open to the close of hour 1, 4, 24, 72; the 24 hours before;
- range of the first 4 and 24 hours; the 24-hour MAE of a long and of a short;
- **baseline**: the same UTC hour on the 30 nearest earlier weekdays without any event of
  the calendar.

`mart_market_event_summary` per type, grouping (all / yields / FOMC decision / expiry size)
and contract: medians of |return| and range against the baseline (`ratio_*`: "the move is
×2.5 of an ordinary day"), share of rises and the median 24-hour return with its 95 %
interval from order statistics (only from 10 events), survival of 3x/5x/10x isolated
positions over 24 hours (MAE above `-(1/L - maintenance margin)`, as `research/event_study.py`),
event and baseline. `fct_market_event_path` holds the hourly path from -24 to +72 hours.

## Reading it

- The size of the move is the robust part: FOMC and CPI move BTC well beyond an ordinary day
  in the first hours. Direction rests on 50-80 events: read the interval, not the median.
- Groups split the history further (13 FOMC days with rising yields): a pattern there is a
  question, not a finding - it has not been through the hypothesis engine's gates.
- The block lists open paper positions that are held through the event (forward test and
  candidates), counted by side.

## Operations

- Extract: `python -m ingestion.extract_events` (DAG task `extract_events`, every 3 hours),
  needs `FRED_API_KEY` (free; `.env`, never logged). Landing zones `fred_vintages`
  (append-only by `realtime_start`) and `fred_release_dates` (snapshot when a list changes).
  `extract_market` adds `DGS2` and `DFEDTARU` to the FRED CSV series.
- Checks: `dq_market_events_calendar_stale` (warn) - a type without its next event within 60
  days: add the next year to the FOMC seed, or FRED has not published the schedule yet (as on
  2026-12-05 for 2027's NFP); `dq_market_events_per_year` (warn); release times in UTC per
  daylight saving (stop); unit tests of the release rule, the schedule, the outcomes and the
  windows.
- Not covered: halvings and ETF decisions (single events, no statistics), token unlocks (no
  free history), other contracts than BTC and ETH.
