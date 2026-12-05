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

### On-chain data (B4b)

CoinMetrics Community API (free, no key): `extract_market` writes
`coinmetrics_btc_1d/<batch>/BTC.json`, one record per day as received (PriceUSD,
CapMrktCurUSD, CapMVRVCur, SplyCur, AdrActCnt, HashRate, FlowInExNtv, FlowOutExNtv,
SplyExNtv), from 2013, a day once every metric has a value; RAW `raw.coinmetrics_btc_1d`,
staging `stg_btc__coinmetrics_1d` (first value seen of a day; realized cap and price from
MVRV), `int_btc__onchain_daily`. A day is published about 01:00-03:30 UTC of the next day,
so a decision on D (and every 3-hourly decision of D) reads D-2. History before the first
batch (`20261205T202639Z`) is CoinMetrics' revised values: exchange flows and supply move
when addresses are attributed later (hindsight), MVRV, supply, addresses and hash rate
barely (source note 164). Checks: unit test (later days and a lag under 2 days change
nothing), ranges, every feature present from 2016, freshness (54 h), the coverage table,
and a warn check of PriceUSD against the spliced 23:00 close (8 %).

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
| on-chain (D-2) | `mvrv`, `realized_price_usd`, `mvrv_chg_30d`, `exch_netflow_7d/30d` (share of supply), `exch_supply_share`, `exch_supply_chg_30d`, `adr_7d_to_365d`, `hash_30d_to_60d` (`int_btc__onchain_daily`) | 2014 |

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

## Grammar btc_v1 (pre-registered 2026-12-05, before its first run)

Written and committed before any label of a BTC rule was read; the criteria below are not
moved after the results. Code: `research/btc_grammar.py` (the rules, in the same commit),
the run in `research/btc_engine.py`.

**Rules: 3 360**, family `btc:` in the hypothesis ledger (`btc:<hash>`, the hash of the
definition with grammar `btc_v1`, cadence and threshold method `discovery_quantiles_v1`),
results in their own registry `data/research/btc_engine/results.jsonl`. The main grammar,
its ledger entries and its freeze are untouched.

| Cadence | Condition features | Regime legs | Horizons | Rules |
| --- | --- | --- | --- | --- |
| 1d (`int_btc__features_daily`) | 20: `ret_1d/7d/30d/90d`, `close_to_sma20`, `close_to_sma200`, `sma50_to_sma200`, `rv_30d`, `rv_7d_to_90d`, `drawdown_365d`, `range_pos_30d`, `funding_7d`, `funding_z_30d`, `oi_chg_7d`, `global_ls_chg_7d`, `taker_buy_share_7d`, `premium_7d`, `vix_chg_7d`, `spx_ret_30d`, `dgs10_chg_30d` | `close_to_sma200` (trend), `rv_30d` (volatility), `vix` (risk appetite) | 1, 3, 7, 14 d | (80 + 232) x 2 x 4 = 2 496 |
| 3h (`int_btc__features_3h`) | 12: `ret_3h/12h/24h/72h`, `rv_24h_to_30d`, `close_to_sma24h`, `close_to_sma168h`, `range_pos_24h`, `premium_24h`, `taker_buy_share_24h`, `volume_ratio_3h`, `oi_chg_24h` | `close_to_sma200`, `rv_30d` (daily, of the decision's day) | 4, 12, 24 h | (48 + 96) x 2 x 3 = 864 |

- Single conditions: a condition feature below q10 / q20 or above q80 / q90 (4 per feature).
- Regime pairs: a regime leg in its low or high third (below q30 / above q70) and a
  condition feature other than the regime itself below q20 / above q80 (4 per pair).
- Sides long and short (no hedged sides: BTC is the hedge), every horizon of the cadence.
- Thresholds: quantiles of the feature over the discovery decisions of the cadence only,
  one fixed value per (feature, level); a feature with < 365 discovery days with a value
  has none (all 20 + 12 + `vix` have >= 479). Left out on purpose: calendar features
  (categorical; seasonality is on the tab) and `days_since_halving` (1.5 cycles in
  discovery), DVOL (282 discovery days), book imbalance (from 2023).

**Periods:** discovery 2016-01-01 .. 2021-12-31, validation 2022-01-01 .. 2025-06-30,
holdout from 2025-07-01 (the main track's): no label exiting on or after it is read (the
query filters on `exit_time`), no feature of a decision from it either. A label whose exit
reaches the end of its period is blanked in that period (exact `exit_time`).

**Labels:** `fct_btc_forward_returns` as built (14 bps round trip, funding in the
perpetual era, MAE / MFE); no event-cost overlay (BTC's book never binds at $10k).

**Gates** (research/engine.py functions, `Settings` defaults except the periods):

1. discovery: >= 30 events on >= 15 days, mean net > 0, MAE p10 above the 3x stop;
2. robustness on discovery: neighbouring levels keep the sign, no year (>= 10 events) with
   a negative mean, no day and no single decision > 20 % of the profit (one series: the
   per-contract check is per decision), still > 0 at twice the costs;
3. validation: one-sided p of the mean from a day-block bootstrap (blocks of max(7, horizon
   in days) days, 5 000 samples), Benjamini-Hochberg at 5 % over every btc rule that
   reached gate 3 (both cadences, one family, separate from the main engine's), mean > 0;
4. placebo on discovery + validation: the same rule on labels permuted within (month, sign
   of BTC's `close_to_sma50`), 1 000 draws, p < 0.05: the rule beats random decisions of the
   same month and trend regime, which removes BTC's drift (always long is not an edge);
5. de-duplication: within a cadence as the engine (Jaccard of decisions > 0.5, or of fire
   days on the same side > 0.5); across cadences, on the same side, Jaccard of fire days
   > 0.5; the rule with the lower validation p stays.

**Perpetual-era check** (a filter after gate 5): over discovery + validation decisions from
2020-01-01 (labels with funding), >= 30 events and mean net > 0. Rules of perpetual-only
features pass or fail it on the same data as gate 1-3.

A **survivor** passes gates 1-5 and the perpetual-era check; survivors are reported long
and short separately and become candidates only in B5. Expected outcome, stated now: few
or none. If none, that is the result: no second pass, no new levels or features, without
the owner's decision.

### Result of btc_v1 (run `20261205T195615Z`, 2026-12-05): no survivor

| Cadence / side | Rules | Gate 1 | Gate 2 | Gate 3 (BH) | Gates 4-5, perpetual era |
| --- | --- | --- | --- | --- | --- |
| 1d long | 1 248 | 861 | 186 | 0 | 0 |
| 1d short | 1 248 | 119 | 16 | 0 | 0 |
| 3h long | 432 | 237 | 16 | 0 | 0 |
| 3h short | 432 | 25 | 0 | 0 | 0 |

- No long and no short signal. 218 rules reached validation; 134 kept a positive mean
  there and 17 had p < 0.05, about what 218 tries give by chance (11); the smallest p is
  0.004, BH q 0.38. Nothing reached the placebo or the perpetual-era check.
- Discovery is BTC's drift: 1d longs pass gate 1 for 69 % of rules, shorts for 10 %; the
  robustness gate then removes most longs by a losing year (577) or a neighbour (220).
- Closest to passing (for the record, not a signal): low 30-day volatility (`rv_30d <
  q30`) with a rise (`ret_7d` or `close_to_sma20 > q80`) -> long 7-14 d, validation mean
  +2.5 .. +4.4 % a trade on 86-92 events. It would still have had to beat the drift in the
  placebo.
- Per the pre-registration: no second pass, no new features or levels, without the owner's
  decision. The ledger has 34 976 hypotheses (31 616 + 3 360 `btc:`).

## Stages

| | What | State |
| --- | --- | --- |
| B1 | 10-year hourly history, splice, DQ | done 2026-12-05 |
| B2 | BTC features (daily, 3-hourly) and labels, leakage tests | done 2026-12-05 |
| B3 | BTC tab, morning block, MCP `btc` | done 2026-12-05 |
| B4 | grammar `btc_v1` pre-registration and run, gates 1-5 | done 2026-12-05: no survivor |
| B5 | candidates, forward clock, intraday alerts | |
