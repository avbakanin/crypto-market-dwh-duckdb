# BTC track (from 2026-12-05)

A separate track for one instrument, BTCUSDT perpetual, traded long and short with leverage:
ten years of history, its own analytics tab, its own hypotheses and forward clock. It
reuses the system's guarantees (immutable landing zone, point-in-time features, labels
with costs and funding, gates, append-only journal, PAPER until the criteria are met) and
shares nothing that could leak into the cross-sectional engine.

## Why separate

The engine and the model rank ~100 coins against each other; BTC is the hedge there, and
the question "where does BTC go" is never asked. A BTC rule times one series. It gets:

- its own rule family and ledger prefix (`btc:`), its own multiple-testing correction, so
  BTC rules neither dilute nor inflate the cross-sectional families;
- its own grammar, pre-registered before its first run (this file), so the cross-sectional
  grammar freeze of 2026-12-04 is untouched;
- its own forward clock and checkpoint. The 2027-06-30 checkpoint stays the main track's.
  BTC track checkpoint: one year after its first registration (gate 6 READY by then, else
  the track keeps only the analytics tab and stops adding rules).

Expectation, stated before any result: one series of ~3 650 days (~29 000 three-hour
decisions) gives low power after correction; finding no rule is a likely outcome and the
analytics tab is useful without one.

## Data (B1)

| Era | Hourly source | Why |
| --- | --- | --- |
| 2015-01-01 .. 2017-08-16 | Bitstamp BTC/USD (public OHLC API, no key) | Binance has no history before 2017-08-17 |
| 2017-08-17 .. 2019-12-31 | Binance spot BTCUSDT 1h (data.binance.vision, checksummed) | no perpetual archive before 2020 |
| 2020-01-01 .. | Binance USD-M BTCUSDT 1h (the pipeline's own) | the traded instrument |

Both older sources are one-off backfills with an overlap of at least a year with the next
source (Bitstamp to 2018-12-31, spot to 2020-12-31): the overlap is a DQ check (hourly
close difference) and gives the splice factor.

`int_btc__price_1h`: one row per hour, the highest-ranked source that traded it (perpetual,
then spot, then Bitstamp), with `source`. Levels are **back-adjusted** like a futures roll:
an older source's prices are multiplied by the median close ratio of the newer source to it
over the first 30 days of their overlap, so no return is invented at a switch and the
latest prices equal the perpetual's. Returns inside an era are the source's own.
Volume-based features exist only in the perpetual era (Bitstamp and Binance spot volumes
are not comparable with it).

## Timing

- Daily decision: D 00:07 UTC, bars to D-1 23:00, entry D 01:00 open (as the main track),
  horizons 1 / 3 / 7 / 14 days.
- Intraday decision: every run, T = 00:07, 03:07, .., 21:07 UTC, bars to T-1h (the hour
  closed at T 00:00), entry at the next hour's open (T+53 min), horizons 4 / 12 / 24 hours.
- Perpetual-era structure data keeps its lags (premium hourly to T-1h, metrics as
  published, spot and book D-2).

## Features and labels (B2)

`int_btc__features_daily` (decision D, bars to D-1; a window needs all its days):

| Group | Columns | From |
| --- | --- | --- |
| momentum | `ret_1d` .. `ret_365d` (1, 3, 7, 14, 30, 90, 180, 365) | 2015-2016 |
| trend | `close_to_sma20/50/200`, `sma50_to_sma200` | 2015-07 |
| volatility | `rv_7d/30d/90d` (daily, from hourly log returns), `rv_7d_to_90d` | 2015 |
| position | `drawdown_365d`, `rise_from_low_365d`, `range_pos_30d` | 2016 |
| calendar | `days_since_halving`, `weekday`, `month_of_year` | 2015 |
| perpetual | funding, open interest, long/short, taker, turnover, breadth (from `int_um__features_daily`); premium, spot share, book imbalance (from `int_um__structure_features_daily`) | 2020-02 .. 2023-01 |
| regime | `dvol_btc`, `dvol_btc_chg_7d`, `stablecoins_chg_30d` | 2020-2021 |
| macro | `vix`, `vix_chg_7d`, `spx_ret_30d`, `dgs10`, `dgs10_chg_30d` (`macros/fred_regime.sql`, shared with `int_market__regime_daily`) | 2015-2017 |

`int_btc__features_3h` (decision T, candles to T-1h): `ret_1h` .. `ret_72h`, `rv_24h`,
`rv_24h_to_30d`, `close_to_sma24h/168h`, `range_pos_24h`, `hour_of_day`, `weekday`; from
2020 `premium_1h/24h`, `taker_buy_share_3h/24h`, `volume_ratio_3h` (3 hours against 30
days), `oi_chg_3h/24h` (snapshot at T-1h), `funding_last`. The day's daily features are
joined by `decision_date`.

`fct_btc_forward_returns` (as `fct_um_forward_returns`): per (cadence, decision_time,
horizon_hours), entry at the open of T+1h, exit at the open of entry + horizon (or the next
traded hour within a day), round trip 14 bps (BTC's sqrt impact of $10k is below the 2 bps
floor every day), funding settled in (entry, exit] in the perpetual era (`era`), MAE / MFE
of the hours from entry to before exit, `max_leverage_long/short` = 1 / (1 % - MAE). Built
on a dense hourly grid with windows (1 s; a range join took 89 s).

Checks: unit tests that days / hours from the decision on change nothing (mutants with a
following frame, `lead`, an unclosed day fail) and labels against hand-computed trades
(a path past the target and funding before the perpetual fail); stop tests on keys,
MAE <= 0 <= MFE, the exit window, the cost, no funding outside the perpetual, and every
price feature from 2016.

## Analytics tab, morning block, MCP (B3)

Marts `mart_btc_daily` and `mart_btc_3h` (features, the feature period's close, outcomes
long and short with MAE per horizon), exported for the dashboard. The tab "BTC"
(`dashboard/app.py`, queries in `dashboard/data.py`): the state now, a 10-year price chart
with the SMA 200, "history in this situation" (per feature: its value now, percentile,
quintile, and what followed the decisions in that quintile - mean long and short, share of
winning longs, the leverage 90 % survived - against always long over the decisions that
have the feature: the perpetual's features start in 2020), survival at 2-20x, seasonality
(hour, weekday, month, year of the halving cycle). The morning message gets a `₿ BTC`
block (`signals/btc.py`, the same queries on the warehouse; three fixed features: close vs
SMA 200, drawdown, 30-day volatility; 14 days). MCP tool `btc`. All CONTEXT.

## Hypotheses (B4-B5)

Grammar `btc_v1`, pre-registered in this file before its first run (B4). Splits: discovery
2016-01 .. 2021-12, validation 2022-01 .. 2025-06, holdout 2025-07 .. (the main track's,
unread), then forward. Thresholds are quantiles of discovery only. Gates 1-5 as the engine
(BH within the family, placebo, Jaccard of fire days), gates 6-7 and the journal as
`signals/candidates.py`. Goal (owner, 2026-12-05): signals for long and short positions.
Telegram: a BTC message after every DAG run (every 3 hours): the state and which rules
fire, long or short, labelled CANDIDATE / PAPER until their criteria are met.

## Stages

| | What | State |
| --- | --- | --- |
| B1 | 10-year hourly history, splice, DQ | done 2026-12-05 |
| B2 | BTC features (daily, 3-hourly) and labels, leakage tests | done 2026-12-05 |
| B3 | BTC tab, morning block, MCP `btc` | done 2026-12-05 |
| B4 | grammar `btc_v1` pre-registration and run, gates 1-5 | |
| B5 | candidates, forward clock, intraday alerts | |
