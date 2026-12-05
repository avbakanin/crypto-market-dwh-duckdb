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

## Labels (B2)

As `fct_um_forward_returns`: taker 5 bps per side plus the sqrt slippage on $10k, funding
settled in (entry, exit] (none before the perpetual, flagged `era`), net long and net short,
MAE / MFE from the hourly path, survival at 2 / 3 / 5 / 10 / 20x on isolated margin.

## Analytics tab (B3)

"BTC": the state now (price, returns, realized vol, drawdown from the high, SMA 50/200,
halving-cycle day, funding, OI, premium, long/short, liquidations, DVOL, macro, the next
events), "history in this situation" (forward return, hit rate, MAE / MFE and the leverage
that survived, per horizon, conditioned on the current quantile of each feature, with the
sample size), seasonality (hour, weekday, month, cycle), event reactions, and the track's
rules, candidates and forward log. Everything there is labelled CONTEXT unless a rule is.

## Hypotheses (B4-B5)

Grammar `btc_v1`, pre-registered in this file before its first run (B4). Splits: discovery
2016-01 .. 2021-12, validation 2022-01 .. 2025-06, holdout 2025-07 .. (the main track's,
unread), then forward. Thresholds are quantiles of discovery only. Gates 1-5 as the engine
(BH within the family, placebo, Jaccard of fire days), gates 6-7 and the journal as
`signals/candidates.py`. Telegram: a `BTC` block in the morning message; an intraday
message only when a BTC candidate fires.

## Stages

| | What | State |
| --- | --- | --- |
| B1 | 10-year hourly history, splice, DQ | in progress |
| B2 | BTC features (daily, 3-hourly) and labels, leakage tests | |
| B3 | BTC tab, morning block, MCP `btc` | |
| B4 | grammar `btc_v1` pre-registration and run, gates 1-5 | |
| B5 | candidates, forward clock, intraday alerts | |
