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
line (`signals/btc.py`: price, 24 h / 7 d / 30 d, DVOL; one line since 2026-12-06, the rest
is in the BTC message of the same run; the quintile table stays on the tab and in MCP).
MCP tool `btc`. All CONTEXT.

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

## On-chain reconnaissance (B4b, discovery only)

Decisions 2016-01-01 .. 2021-12-31 and labels exiting before 2022-01-01; nothing of
validation or holdout was read. Always long: +1.8 % (7 d) / +3.9 % (14 d) a trade over
2 178 decisions (the drift).

- **Crashes** (`ret_14d <= -25 %`, first day of a cluster, 45-day cooldown): six. Followed
  by a rise (90 d): 2017-09-15 (+403 %), 2020-03-13 (+108 %), 2021-05-20 (+22 %); by a
  further fall: 2017-12-31 (-45 %), 2018-03-17 (-20 %), 2018-11-21 (-15 %). No on-chain
  feature separates the two groups: MVRV 2.37 / 1.38 / 2.13 against 2.94 / 1.55 / 0.98
  (the lowest, 2018-11, kept falling), 30-day exchange netflow +0.2 / 0.0 / +0.8 % of
  supply against +1.2 / +0.3 / +0.6 %, the trend (`sma50_to_sma200`) and hash rate overlap
  too. Three against three is no sample: a crash classifier cannot be learned here.
- **Quintiles over every discovery day** (net long 14 d): exchange outflows are the most
  monotonic (`exch_netflow_7d` lowest fifth +8.0 %, 68 % winners; highest -0.5 .. +2.5 %;
  `exch_supply_chg_30d` lowest fifth +8.2 %, 72 %), and inflows in a downtrend lose for a
  long (-2.4 .. -3.7 %, 69-71 days), so gain for a short. But that history is hindsight
  (source note 164). MVRV is U-shaped: the lowest fifth (<= 1.34) +4.7 % and the highest
  (>= 2.51) +7.7 %, the best long: "high MVRV -> short" is contradicted by discovery.
  Active addresses and the 30/60-day hash rate show no monotonic relation (the lowest
  hash fifth, "miner capitulation", +0.4 %, worse than the drift).
- The perpetual's data has two years of discovery: 92 downtrend days with funding, 57 with
  open interest; a capitulation with funding < 0 happened on 8 discovery days.

## Grammar btc_v2 (pre-registered 2026-12-05, before any run): no rule registered

Written and committed before any btc_v2 label of validation or holdout was read. Code:
`research/btc_grammar_v2.py` (the candidates, the flags, `REGISTERED`), the power in
`research/btc_power.py`, its table `docs/btc_v2_power.csv`.

**Candidates: 26 daily rules** (cadence 1d, horizons 3 / 7 / 14 d), each with its logic in
one line: on-chain valuation (MVRV low -> long, high -> short), exchange flows (outflows ->
long, inflows in a downtrend -> short), the owner's downtrend short with overheated longs
(downtrend = `sma50_to_sma200 < 0` and `close_to_sma200 < 0`, with funding above the
baseline, a funding spike, rising open interest or a positive premium), and capitulation
(a crash with open interest cut and/or funding < 0 -> long, perpetual era). Quantile legs
are discovery quantiles (as btc_v1); the perpetual's legs are fixed flags where a
discovery quantile would be stale (funding 7d above Binance's baseline 0.01 % / 8 h, i.e.
0.0021; funding < 0; premium > 0; MVRV < 1). The 3-hour cadence is left out (no candidate
reads intraday data, and each test lowers the power of the others).

**Power criterion** (fixed before the table was computed): from discovery only, the
expected validation events (fire rate x 1 277 days) and the standard error of the
validation mean (gate 3's day-block bootstrap on the discovery fires, scaled to the
expected events); minimum detectable effect at 80 % power for one-sided BH at 5 % in the
family `btc:` in the worst case (one true rule: alpha / m), m = btc_v1's 218 records at
gate 3 + the 26 candidates = 244 (z 3.53). A candidate is registered only if its
discovery mean net > 0, its expected validation events >= 30 (a minimum of events: note
163's one-event p) and its power >= 80 % if validation repeated the discovery mean -
generous, since a selected rule's discovery mean overstates what follows.

| # | Rule | Logic | Disc. events | Disc. mean | Val. events exp. | MDE | Power | Power, own family | Dropped |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | mvrv < q10 -> long 14d | deep under realized cost: holders capitulated, sellers exhausted | 220 | +5.0 % | 128 | 14.7 % | 2 % | 8 % | power |
| 2 | mvrv < q10 -> long 7d | the same, shorter hold | 220 | +2.1 % | 128 | 7.4 % | 1 % | 5 % | power |
| 3 | mvrv < q20 -> long 14d | the same at a looser level | 439 | +4.7 % | 255 | 11.2 % | 4 % | 15 % | power |
| 4 | price below realized price (mvrv < 1) -> long 14d | price below the average coin's cost basis: historic accumulation zone | 140 | +3.3 % | 260 | 9.8 % | 2 % | 7 % | power |
| 5 | mvrv > q90 -> short 14d | far above cost basis: profit-taking supply overhangs | 220 | -7.6 % | 128 | 25.5 % | 0 % | 0 % | mean <= 0 |
| 6 | mvrv > q90 -> short 7d | the same, shorter hold | 220 | -3.7 % | 128 | 12.1 % | 0 % | 0 % | mean <= 0 |
| 7 | drawdown_365d < q10 and mvrv < q20 -> long 14d | deep drawdown at low valuation: value, not a falling knife | 219 | -0.5 % | 127 | 15.1 % | 0 % | 0 % | mean <= 0 |
| 8 | exch_netflow_7d < q20 -> long 7d | coins leaving exchanges: less supply for sale | 439 | +3.8 % | 255 | 5.5 % | 30 % | 54 % | power |
| 9 | exch_netflow_7d < q20 -> long 14d | the same, longer hold | 439 | +8.0 % | 255 | 11.1 % | 35 % | 60 % | power |
| 10 | exch_netflow_30d < q20 -> long 14d | a month of outflows: sustained accumulation | 439 | +7.2 % | 255 | 10.8 % | 26 % | 50 % | power |
| 11 | exch_supply_chg_30d < q20 -> long 14d | exchange balances falling: supply squeeze | 439 | +8.2 % | 255 | 10.6 % | 44 % | 69 % | power |
| 12 | downtrend and exch_netflow_7d > q80 -> short 7d | coins sent to exchanges in a downtrend: holders preparing to sell | 70 | +1.5 % | 130 | 10.4 % | 0 % | 1 % | power |
| 13 | downtrend and exch_netflow_7d > q80 -> short 14d | the same, longer hold | 70 | +3.1 % | 130 | 17.4 % | 0 % | 2 % | power |
| 14 | downtrend and exch_supply_chg_30d > q80 -> short 14d | exchange balances rising in a downtrend: supply overhang | 69 | +2.1 % | 128 | 13.6 % | 0 % | 1 % | power |
| 15 | downtrend -> short 7d | below a falling SMA200: the trend continues | 540 | -1.1 % | 1000 | 2.8 % | 0 % | 0 % | mean <= 0 |
| 16 | downtrend -> short 14d | the same, longer hold | 540 | -2.1 % | 1004 | 5.9 % | 0 % | 0 % | mean <= 0 |
| 17 | downtrend and funding 7d above the baseline -> short 3d | longs pay above baseline against the trend: crowded, fuel for a flush | 5 | -5.6 % | 9 | 7.3 % | 0 % | 0 % | mean <= 0 |
| 18 | downtrend and funding 7d above the baseline -> short 7d | the same, longer hold | 5 | -3.9 % | 9 | 13.3 % | 0 % | 0 % | mean <= 0 |
| 19 | downtrend and funding_z_30d > q80 -> short 7d | funding spiking against the trend: late longs | 20 | -9.0 % | 37 | 9.8 % | 0 % | 0 % | mean <= 0 |
| 20 | downtrend and oi_chg_7d > q80 -> short 3d | leverage built into a downtrend: liquidation fuel | 3 | +0.0 % | 8 | 9.3 % | 0 % | 0 % | events |
| 21 | downtrend and oi_chg_7d > q80 -> short 7d | the same, longer hold | 3 | -0.3 % | 8 | 8.3 % | 0 % | 0 % | mean <= 0 |
| 22 | downtrend and premium 7d > 0 -> short 7d | perp above spot in a downtrend: longs chase a bounce | 6 | -4.2 % | 11 | 7.6 % | 0 % | 0 % | mean <= 0 |
| 23 | ret_7d < q10 and oi_chg_7d < q20 and funding 7d < 0 -> long 7d | crash with leverage flushed and shorts paying: forced selling is done | 2 | +4.6 % | 5 | 3.2 % | 100 % | 100 % | events |
| 24 | ret_7d < q10 and oi_chg_7d < q20 and funding 7d < 0 -> long 14d | the same, longer hold | 2 | +3.1 % | 6 | 4.3 % | 36 % | 61 % | events |
| 25 | ret_7d < q10 and funding 7d < 0 -> long 7d | crash with shorts paying: crowded short side, squeeze risk | 8 | +16.9 % | 15 | 20.9 % | 50 % | 74 % | events |
| 26 | ret_7d < q10 and oi_chg_7d < q20 -> long 7d | crash with open interest cut: liquidations cleared | 43 | +0.8 % | 116 | 6.7 % | 0 % | 1 % | power |

**Result: 0 of 26 detectable, so none is registered and btc_v2 has no run.** The best,
falling exchange supply -> long 14 d, has 44 % power at m = 244 (69 % even as its own
family of 26, which is not the criterion), and its history is hindsight; the owner's
downtrend shorts lose in discovery (a bull market) or have 8-37 expected validation
events; three capitulation rules have 5-15 (the 99.8 % "power" of rule 23 is two
discovery events), the fourth earns +0.8 % with 0.1 % power. One series with 3.5 years of validation cannot confirm a timing rule of a
plausible size after BH over the family: a 14-day rule fires on overlapping days, so its
~250 events are about 90 independent periods at most.

**Protocol that would have applied** (recorded for a later grammar; unchanged without the
owner's decision): gates 1-5 and the perpetual-era check as btc_v1, BH over the whole
family `btc:` (btc_v1's records included), a rule with < 30 validation events or < 15
validation days cannot pass gate 3 (its p counts as 1 in the family); a survivor opens the
holdout once: decisions from 2025-07-01 with labels exiting before the opening day, it is
confirmed if it has >= 15 holdout events and a mean net > 0, else it is dropped; the
holdout is read for no other rule and never again for this one. Candidates that were not
registered were never evaluated on validation and are not in the ledger (34 976). Per the
pre-registration: no second pass, no new candidates or levels, without the owner's
decision.

## Volatility and leverage (B4b)

Expected volatility of BTC over 4 / 12 / 24 hours and 3 / 7 / 14 days and the leverage a
long or short survives, per 3-hourly decision: `mart_btc_risk` (exported; the BTC tab, the
`₿ BTC` block, MCP `btc`, the BTC message). CONTEXT, not a signal.

- **Inputs** (`int_btc__rv_3h`, candles to T-1h on a dense hourly grid): mean squared hourly
  log return over 24 / 168 / 720 hours, and an EWMA of squared returns (closed form
  lambda^t * sum(lambda^-k r2_k): exact for lambda near 1, it would overflow for lambda <
  ~0.993 over ten years, so a stop test checks it is finite).
- **Models** (`research/btc_vol.py`, seed `config/btc_vol_model.csv`): HAR in logs and EWMA,
  one fit per hold, on 2016-2021, tested on 2022-01 .. 2025-06 (the holdout's realized
  variance unread). Rule fixed before the test: HAR unless EWMA's QLIKE is > 5 % lower.
  The chosen model is refit on 2016-01 .. 2025-06. A longer hold's variance is at least a
  shorter one's (a running maximum over the holds).
- **Events**: an FOMC or CPI release inside the hold, [entry, exit) (a release at the entry
  hour is in the trade, one at the exit hour is not), adds (ratio² - 1) x its window of normal
  hourly variance, the ratio being BTC's mean absolute return after such releases against
  ordinary days (`mart_market_event_summary`: FOMC 2.5 over 4 h, 1.6 over 24 h; CPI 1.5 /
  1.2): the 4-hour ratio for a hold under 24 hours, else the larger effect.
- **Leverage** (seed `config/btc_mae_quantiles.csv`): a trade's MAE (`fct_btc_forward_returns`)
  in sigmas of its forecast; the lower quantile at 1 - p gives the adverse move p of trades
  stayed above, and the leverage whose liquidation distance (1 / L - 1 % maintenance) it
  does not reach, rounded down. The move only deepens with the hold (a running minimum:
  a 14-day trade's path includes its first 7 days, though the quantile of fewer long trades
  can come out shallower), so a longer hold never gets more leverage. Below 1x (2017-2021
  at 99 %) no leveraged position survives.

Test 2022-01 .. 2025-06 of the models fit on 2016-2021 (`docs/btc_vol_check.csv`); survived =
the share of test trades whose MAE stayed above the fit period's quantile (target 90 / 95 /
99 %):

| Hold | QLIKE HAR | QLIKE EWMA (lambda) | Model | log R² | Long survived 90 / 95 / 99 % | Short survived 90 / 95 / 99 % |
| --- | --- | --- | --- | --- | --- | --- |
| 4 h | 0.918 | 0.971 (0.985) | HAR | 0.27 | 89.3% / 94.9% / 99.1% | 88.7% / 94.3% / 98.9% |
| 12 h | 0.588 | 0.653 (0.985) | HAR | 0.31 | 90.1% / 95.2% / 99.2% | 89.1% / 93.8% / 99.1% |
| 24 h | 0.451 | 0.513 (0.985) | HAR | 0.31 | 90.2% / 95.4% / 99.3% | 89.1% / 95.0% / 99.1% |
| 3 d | 0.312 | 0.338 (0.997) | HAR | 0.30 | 91.0% / 95.9% / 99.3% | 91.0% / 95.2% / 99.1% |
| 7 d | 0.246 | 0.263 (0.997) | HAR | 0.31 | 92.2% / 96.0% / 98.5% | 93.8% / 97.0% / 99.6% |
| 14 d | 0.235 | 0.190 (0.999) | EWMA | 0.17 | 88.5% / 93.0% / 100.0% | 93.2% / 96.4% / 99.6% |

HAR wins 4 hours .. 7 days, EWMA 14 days (QLIKE 0.188 with the running maximum). The forecast
explains about a quarter to a third of the log realized variance (typical for BTC); the
leverage is calibrated out of sample within 1-4 points of its target. SQL and Python agree
to 1e-14 on every decision.

## BTC message (B5)

`signals/btc_message.py`, the DAG's `btc_message` task after the DQ log check: every run
(every 3 hours) sends one Telegram message for BTC's newest 3-hourly decision, marked
CONTEXT, not a signal. Its parts:

- state: price, 3 h / 24 h / 7 d / 30 d returns, vs SMA 200, drawdown from the 365-day
  high, 30-day volatility (of the last daily close, labelled "close D-1": they stand still
  between the day's messages); MVRV and realized price (day D-2, so labelled), funding, open
  interest over 24 h in USDT and in coins (the USDT value moves with the price: on a fall it
  hides new positions; the coins' change, `oi_coins_chg_24h`, is shown and logged only, no
  registered rule reads it), premium;
- expected move with its price range and the leverage a long or a short survives at
  95 / 99 % (`mart_btc_risk`, events in the window included); a hold whose own forecast is
  below the shorter hold's reads "at least ±" (the running maximum floors it);
- the 5 most similar days before the holdout (z-distance on the 30-day return, vs SMA 200,
  drawdown, volatility, MVRV; 14 days apart) with their next 7 / 14 days long and 30 days
  price, and the median of the 10 nearest against every day's;
- when BTC is down 15 % or more in 14 days: the crashes before the holdout (14 days down
  25 %, 45 days apart) and what followed;
- which rules fire: none, since no BTC rule passed its gates (btc_v1 0 of 3 360, btc_v2 0
  of 26 with the power to be tested; later messages of the day say only "Rules: none
  fires."), and a line for btc_v3 (forward only, below);
- in the day's first message, once 20 holds have closed: the leverage check (below);
- MVRV missing for D-2 (CoinMetrics late) reads "MVRV - (CoinMetrics of D-2 not in yet)".

The past compared with ends 31 days before the holdout, so no outcome inside it is read.
One message per decision: `data/signals/btc/<T>.txt` is written after sending; a decision
sent already, or older than 6 hours, is skipped. The first message of a UTC day is full; the
later ones leave out the similar days, the crashes and the leverage check (they change
slowly). The morning message's ₿ BTC line leaves the expected move and the leverage to this
message. No candidates or CANDIDATE / PAPER marks: they need a survivor.

## Forward journal and leverage check (from 2026-12-06)

Every sent decision is appended to `data/signals/btc/journal.jsonl` (backed up as an
append-only file; each line has the sha256 of the line before): the decision time, the
3-hour and daily state, the six holds' sigma, sigma with events, the 95 / 99 % leverage, the
events in the window, BTCUSDT's liquidations (below) and the btc_v3 rules that fire - as
they were at T. CoinMetrics revises its past and the vol seeds may be refit; the journal is
the record that does not move.

**Leverage check**: for every logged hold whose label has closed (`fct_btc_forward_returns`:
the 3-hour cadence for 4 / 12 / 24 hours, the daily cadence - decisions at 00:00 UTC - for
3 / 7 / 14 days), the logged leverage survived when it is at or below the most the hold's
path allowed (`max_leverage_<side>`, the same 1 % maintenance margin). The day's first
message shows the share per side for the 95 % and 99 % lines once 20 holds have closed.
Holds of consecutive decisions overlap: the share is a calibration readout, not a test.

## Grammar btc_v3 (pre-registered 2026-12-06, forward only)

Written and committed before its first decision (2026-12-06 12:00 UTC). Code:
`research/btc_v3.py`; inputs logged by the BTC message (`signals/btc_message.py`). Not in
the ledger: no history is evaluated, so nothing is selected from it.

**Why forward only.** btc_v1 found no survivor; btc_v2 showed that one series with 3.5
years of validation has no power for a timing rule after BH over the family. More rules on
the same history would only spend the same data again. btc_v3 uses an input with no
history at all - BTCUSDT's forced orders from the liquidation collector (from 2026-11-28) -
and is judged only on decisions logged after registration.

**Feature**: USD notional of BTCUSDT liquidations of one side (`liquidated_side`) in the 3
hours before T, against the median of that side's 3-hour windows over the 30 days before
(empty windows count as 0, windows aligned to T). Defined once 14 days are collected and
the collector's data reaches T - 30 minutes; otherwise nothing fires (the state is still
logged). The 10x multiple is "an order of magnitude above normal", fixed without outcomes;
before registration only the feature's distribution over 8 days was looked at, never a
price after a liquidation.

| Rule | Condition | Position | Logic |
| --- | --- | --- | --- |
| `liq_flush_long` | long liquidations 3 h >= 10 x median | long 24 h | forced selling is done, the price snaps back |
| `liq_squeeze_short` | short liquidations 3 h >= 10 x median | short 24 h | forced buying is done, the price falls back |

**Outcome**: `net_return_<side>` of the 3-hour decision's 24-hour label (14 bps round trip,
funding). Overlapping fires count once: after a counted fire, the next counts from its exit.

**Decision** (once per rule, never moved): on its first 30 closed counted fires, passed if
the mean net > 0 with a one-sided t-test p < 0.025 (Bonferroni over the two rules), else
failed. Without 30 closed fires by 2027-12-06: no power, closed. While collecting, the
message shows only the count of closed fires, not the running mean. A passed rule becomes a
BTC CANDIDATE only by the owner's decision; a failed one is not retried with another
multiple or window.

**Power, stated now**: a 24-hour BTC trade's sd is ~3.5 %; 30 fires detect a mean of ~1.8 %
per trade at 80 % power (z 1.96 + 0.84). Only a large effect can pass; the expected outcome
is no power or failed. The value is the forward record itself.

## Stages

| | What | State |
| --- | --- | --- |
| B1 | 10-year hourly history, splice, DQ | done 2026-12-05 |
| B2 | BTC features (daily, 3-hourly) and labels, leakage tests | done 2026-12-05 |
| B3 | BTC tab, morning block, MCP `btc` | done 2026-12-05 |
| B4 | grammar `btc_v1` pre-registration and run, gates 1-5 | done 2026-12-05: no survivor |
| B4b | on-chain data (CoinMetrics), reconnaissance on discovery, grammar `btc_v2` with power; volatility forecast and leverage | done 2026-12-05: 0 of 26 detectable, none registered; `mart_btc_risk` |
| B5 | BTC message after every run; candidates, forward clock, intraday alerts | done 2026-12-05: CONTEXT message; no candidates (no survivor) |
| B6 | forward journal, leverage check, grammar `btc_v3` (liquidations, forward only) | registered 2026-12-06; decision on 30 closed fires or 2027-12-06 |
