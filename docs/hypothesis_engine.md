# Hypothesis engine (design, 2026-11-28)

The system generates entry rules, tests them in several gates and follows the
survivors in a paper journal, without anyone in the loop. Decided with the owner:
simple rules only (thresholds on one or two features, no ML), survivors register as
paper versions automatically, real money only by the owner's decision.

## Principle

Re-testing on the same data does not make a rule more likely true; it only removes
fragile ones. Only gates with new, independent information raise the probability:
another period, matched random entries, the future. Every gate is therefore marked
*filter* (same data, removes fragile rules) or *evidence* (new information). The
number of rules ever tested is counted, and the corrections use it.

## Rules

- Grammar, fixed and versioned: an event is a condition on one or two features of
  `day x contract` (quantile thresholds of the feature's history up to that day, so no
  look-ahead), plus side (long / short) and horizon (1 / 3 / 7 / 14 d). Features: past
  returns, realized volatility, OI change, funding z, premium, spot share of volume,
  spot taker flow, book depth and imbalance (D-2 for spot and depth), liquidations once
  history allows, market regime. Grammar v1: 15,872 rules (below); the count is the
  grammar's size, not the number of runs.
- A rule is frozen by its definition's hash; a new grammar version adds rules, it never
  re-scores old ones as new. The hypothesis ledger counts the cumulative grammar.
- Labels: `fct_um_forward_returns` (net of taker fee, slippage, funding; MAE / MFE).
  Event cost per side: the larger of the labels' sqrt model and the book, 0.5 x 1 % x
  $10k / min(bid, ask depth within 1 %) of the entry day (the book is thinner than the
  model on 1-11 % of days of 2025-26; the model is used alone before 2023). The labels'
  formula stays (the forward test is scored on it).

## Gates

| # | Gate | Data | Kind | Passes when |
|---|---|---|---|---|
| 1 | Discovery | 2020-01 .. 2023-06 | filter | events >= 30 on >= 15 distinct days; mean net > 0; MAE p10 above the leverage stop |
| 2 | Robustness | same | filter | neighbouring thresholds keep the sign (a plateau, not a peak); every year of the period non-negative or too few events; no single contract or day > 20 % of the profit; still > 0 at 2x costs |
| 3 | Validation | 2023-07 .. 2025-06 | evidence | mean net > 0 with a block bootstrap by date (events cluster on days: effective N is days, not events); Benjamini-Hochberg over every rule that reached gate 3, cumulative across grammar versions |
| 4 | Matched placebo | 2020 .. 2025-06 | evidence | beats random entries of the same contracts, months and market regime (the existing placebo protocol), not just zero |
| 5 | De-duplication | - | filter | among survivors whose event sets overlap (Jaccard > 0.5), or that take the same side on mostly the same days (Jaccard of event days > 0.5), only the best is kept: correlated rules are one bet |
| 6 | Forward paper | from registration | evidence | sequential: ready after >= 60 trade days (decision days with closed entries) and >= 183 days with P(mean > 0) >= 0.95 on the registration prior and on the forward record alone, a signal only by the owner's confirmation; killed after >= 20 trade days when P < 0.2 on the prior or P < 0.05 on the forward record alone |
| 7 | Live monitoring | rolling | evidence | demoted when the last 90 days alone (flat prior) give P(mean > 0) < 0.2; calibration on the dashboard |

Data after 2025-06 served as the LightGBM holdout (spent); for engine rules it is
used only from gate 6 on, as part of the forward record, never for selection.

## Probability of an entry

- Winner's curse correction learned by the system itself: over all rules that passed
  gate 1, regress their validation mean on their discovery mean; the slope (expected
  well below 1) shrinks every rule's discovery estimate.
- Hit rate and mean return per rule: empirical Bayes (beta-binomial for the hit rate,
  normal-normal for the mean) with the prior from all gate-3 rules, updated by forward
  outcomes.
- The funnel scores itself: the share of gate-5 survivors that later pass gate 6 is the
  prior probability that a new survivor is real; it replaces the default once >= 10
  rules have finished gate 6.
- Calibration: entries are binned by predicted probability; realized hit rates per
  bin go to the dashboard; a bin off by more than its interval flags the rule.

## Running

- Weekly DAG task (Sunday, after the daily build): gates 1-5 on the history, register
  new survivors as paper versions (append-only, hashed). Daily: gate 6/7 bookkeeping for
  every registered rule, from the 00:07 run, like the forward test.
- Telegram: an entry carries the rule, side, horizon, probability, expected net return
  and MAE p10; "CANDIDATE" until gate 6 is passed. Promotion to "SIGNAL" needs the
  owner's confirmation.
- Tables: `research` results in `data/research/`, the journal in `data/signals/`
  (not a cache, backed up), dbt staging and marts over both, a dashboard tab with the
  funnel (rules per gate) and calibration.

## What the owner receives

The owner trades; the system finds situations, matches today's contracts to them
after the daily close and reports what history says. No orders.

- Entry message (rules past gate 5): contract, situation (the rule in words), side,
  horizon; historical cases, hit rate, median and mean net return; MAE p10 (the
  leverage that would have survived, a stop beyond it) and MFE median (a target);
  book depth at +-1 % and the position size that keeps slippage small; the probability
  after corrections; CANDIDATE or SIGNAL.
- The daily screener (untested situations) gets the same history per line: cases,
  median net return, hit rate, MAE p10, marked "untested".
- Trader's tools: stop and target from MAE / MFE, leverage survival, size from
  volatility and depth, holding horizon. Classic indicators (RSI, breakouts, distance
  from moving averages) enter the grammar as features, tested like any other.
- Daily bars only: one entry decision a day (01:00 UTC), holds of 1-14 days.

## Implementation of gates 1-5 (2026-11-29)

- `research/grammar.py`, v1: 31 features (`FEATURES`: price, trend, volatility, volume;
  funding, OI, L/S; premium, spot share and taker flow, book depth and imbalance; BTC trend
  and breadth). Single conditions below q10 / q20 or above q80 / q90 (124), pairs of two
  features on the q20 / q80 tails (1,860), x long / short x 1 / 3 / 7 / 14 days = 15,872
  rules. A threshold is the quantile of every member's value on every decision day before
  the month began (defined after 60 days of history). The hash of the definition (with
  the threshold method) is the rule.
- `research/engine.py`, `python -m research.engine`. Gate parameters (`Settings`, in every
  manifest): discovery 2020-01 .. 2023-06, validation 2023-07 .. 2025-06, a label whose exit
  reaches the next period is blanked; gate 1: >= 30 events on >= 15 days, mean > 0, MAE p10
  above the 3x liquidation distance; gate 2: neighbours on the level grid q05 / q10 / q20 /
  q30 and q70 / q80 / q90 / q95 keep the mean > 0, no year with >= 10 events below 0, no
  contract or day > 20 % of the summed net, mean > 0 at twice the costs; gate 3: one-sided
  p from the block-bootstrap standard error (blocks of max(7, h) days, 5,000 resamples),
  BH at FDR 5 %; gate 4: 1,000 permutations of the labels within (contract, month, BTC
  above / below its SMA50), p < 0.05; gate 5: survivors ordered by validation p, Jaccard of
  (day, contract) event sets > 0.5 drops the later one.
- Records in `data/research/engine/` (not in git): `results.jsonl`, append-only, the first
  evaluation of every rule (gates 1-2, validation statistics), never re-scored; the BH
  family is every rule in it that reached gate 3. Every grammar rule goes to the
  hypothesis ledger as `rule:<hash>` once. A run writes `<run_id>/rules.parquet` (gates
  passed), `survivors.json` (with whole-period events, hit rate, median, MAE p10) and
  `manifest.json` (funnel, settings, week, git).
- Weekly: DAG task `hypothesis_engine` after `signals` and `screener` (also when
  they skipped), the
  first run of the week from Sunday 00:07 UTC; later runs exit 99 (skipped). The periods
  are fixed, so a run evaluates only rules a new grammar version adds and re-runs gates 3-5
  over the whole family.
- Tests (`tests/test_engine.py`): a rule planted in synthetic data passes 1-5, noise
  reaches gate 3 and nothing passes; thresholds do not change when later rows are dropped
  (mid-month cut); labels exiting into the next period change nothing; ledger and BH
  family counts. Mutants killed: thresholds over the whole sample or with the current
  month, labels not blanked at period ends, ledger recording only gate-3 rules, BH over
  the run's own rules, known rules scored again.
- First run (2026-11-29, source note 145, before the day check of gate 5): 15,872 -> gate 1:
  4,372 -> gate 2: 325 -> gate 3:
  41 -> gate 4: 24 -> gate 5: 16, all long and all conditioned on the market: 10 on a
  strong BTC trend, 6 on a market dip.

## Candidates: gates 6-7, the message, the dashboard (2026-11-29)

- Gate 5 also merges rules on the same side whose event days overlap by Jaccard > 0.5: the
  first run's 16 survivors were other coins on the days of the same market move. With it:
  6 survivors (run `20261129T102104Z`), all long, every one conditioned on the market.
  None picks coins: the mean net beyond the day's average member is -0.5 .. +0.7 % against
  +4 .. +12 % in all (source note 146).
- Probability: empirical Bayes over the gate-3 family (325 rules, selected on discovery,
  so their validation numbers are unbiased): normal prior for the mean net (mean 2.7 %,
  sd 2.2 %), beta for the hit rate; a survivor's validation evidence on it is its
  posterior (the winner's curse shrinkage; the discovery-on-validation regression is not
  used: validation alone is unbiased). The funnel prior (share of survivors passing gate
  6) waits for 10 finished rules.
- `signals/candidates.py`, files in `data/signals/candidates/` (backed up with
  `data/signals`): `registry.jsonl` (the engine registers new survivors, append-only;
  entries from the next decision day), `log/<D>.json` (chained like the forward test's
  log, written before 01:00 UTC with the clock read again before writing; missed days
  logged as missed; per rule the members meeting it and the probabilities quoted that
  day), `status.json` (rebuilt each morning: state, posterior, entries with outcomes).
  Promotion to SIGNAL: a line `hash,promoted_on` in `config/candidate_promotions.csv`.
- Gates 6-7 count trade days, not entries: a market-wide rule enters most members on one
  day, and those entries are one bet. The forward record moves the mean from 10 trade days
  on (block bootstrap by day, standard error floored at 0.2 %). Gate 7 reads the 90-day
  window without the registration prior: on that prior 90 days at -3 % a trade still read
  P = 0.67. Killed and demoted are final.
- Gate 6 reads the forward record alone too (review 2026-12-04, before any closed entry):
  the prior comes from one validation period (2023-07 .. 2025-06, a bull market; all nine
  candidates are long), and the block length is not the reason it is narrow (the standard
  error of the nine is the same with blocks of 7 to 90 days). On it a forward +0.5 % a
  trade read ready after 60 trade days (record alone P 0.63) and -2 % a trade was not
  killed (P 0.28; alone 0.02). Now ready also needs P >= 0.95 of the record alone (flat
  prior), and a kill also comes when the record alone gives P < 0.05 (its 95 % interval
  below 0). `status.json` has `forward_p_edge`.
- The morning message (task `screener`): the CANDIDATE section, then the market context.
  Per rule: conditions, side, horizon, state; P(edge > 0), expected hit rate and net (the
  posterior); history (cases, median, mean, excess over the day's average member, marked
  "market timing" when it is below a fifth of the mean); stop beyond MAE p10 with the
  leverage that survives it, target at the MFE median; forward trade days; the members
  (three most traded for a market-timing rule, else six) with book depth within 1 % and
  the size that keeps slippage at 10 bps.
  Rules of one side that share a coin on the day (transitively) are one bet, not
  several: one block "N rules = one bet on a market rebound" (or drop; "on the same coins"
  when not all are market timing) with the union of coins, the three most traded, the
  coins common to all, the exit of each horizon, the size of the whole bet at equal
  weights (coin count times the thinnest book's size at 10 bps; coins without book depth
  are not sized), then a line per rule. A rule on an instrument stays alone.
- dbt: `stg_signals__candidate_rules`, `stg_signals__candidate_entries` (status.json),
  `stg_signals__engine_runs` (manifests); marts `mart_hypothesis_funnel`,
  `mart_candidate_status`, `fct_candidate_entries`, `mart_candidate_calibration` (quoted
  p_hit in bins of 0.1 against the realized share of gains, Wilson 95 %); exported; the
  dashboard tab "Candidates". status.json is rebuilt after the build, so the tab lags a run.
- Tests (`tests/test_candidates.py`) and mutants killed: a log written after the entry,
  the chain not checked, a kill that is not final, entries counted instead of trade days,
  gate 7 on the registration prior, gate 5 without the day check, a missed day skipped.

## Instruments for market-timing rules (2026-12-03)

The six candidates time the market (excess over the day's average member about 0) and
meet 10-100 members at once. `research/instruments.py` compares, on the days each rule
fires over discovery and validation (2020-01 .. 2025-06, the holdout unread, the engine's
event costs), the rule's coins (equal weights) with BTCUSDT, ETHUSDT and the day's top 10
by turnover (equal weights). It is not a gate: it filters no rule, it chooses the vehicle.

- Measures: per trade day the mean and median net of the instrument's positions and the
  hit rate of that day net (one BTC position against 10-100 coins: compared day by day);
  per position MAE p10 with the leverage it survives (isolated margin, as the message) and
  the MFE median; per day with a book for every leg the depth within 1 % of the thinnest
  leg and the size of the whole position at 10 bps on every leg.
- Decision, fixed before the results: an instrument qualifies when its day net beats
  0.8 x the coins' on the same days (one-sided p < 0.05 / 3, block bootstrap by day,
  blocks max(7, horizon)) and it has a higher MAE p10 or a larger size at 10 bps; the
  qualifier with the highest mean is traded, else the coins. Three comparisons per rule
  enter the ledger (`instrument:<hash>:<instrument>`, kind `instrument`).
- Records: `data/signals/candidates/instruments.jsonl`, append-only, one decision per rule
  (`python -m research.instruments`; the engine runs it for new registrations). With an
  instrument the log offers its legs from the day after the decision (`instrument`,
  `members` in the log), gate 6 follows its posterior (its validation on the family prior
  of the same instrument on the days of all 325 gate-3 rules) and the message says "trade
  BTCUSDT ... instead of the N members". A rule that keeps its coins gets one line of the
  alternatives on its days. dbt: `stg_signals__candidate_rules.instrument`.
- Result (decided 2026-12-03, source note 147): no instrument qualifies for any of the
  six, the coins stay. Per trade day:

| rule | coins | BTC | ETH | top 10 |
| --- | --- | --- | --- | --- |
| rv_30d < q20, btc_ret_30d > q80 (297 d) | +5.2 %, MAE -14 % | +3.6 %, -10 % | +4.5 %, -12 % | +4.9 %, -20 % |
| funding_7d > q80, btc_ret_7d < q20 (123 d) | +7.8 %, -27 % | +2.8 %, -13 % | +4.0 %, -16 % | +3.8 %, -22 % |
| rel_btc_ret_7d < q20, btc_ret_7d < q20 (303 d) | +3.0 %, -25 % | +1.6 %, -14 % | +2.0 %, -20 % | +2.2 %, -25 % |
| top_position_ls < q20, breadth_sma20 < q20 (200 d) | +4.4 %, -20 % | +3.0 %, -13 % | +2.4 %, -17 % | +4.5 %, -24 % |
| breadth_sma20 < q10 (158 d) | +4.4 %, -26 % | +2.7 %, -13 % | +3.0 %, -21 % | +3.5 %, -25 % |
| close_to_sma20 < q20, btc_ret_30d > q80 (164 d) | +5.4 %, -20 % | +3.6 %, -11 % | +6.4 %, -13 % | +6.3 %, -21 % |

  BTC and ETH are always safer and 10-100x deeper (size at 10 bps $18-23M and $8-10M
  against $43k-1.8M for the coins), but earn 30-60 % less; the closest, ETH and the top
  10 for the last rule, are not shown to be as good on 164 days (p 0.11 and 0.07).

## Grammar v2: factors, regime, hedged sides (2026-12-03)

Grammar v1's survivors are all long and all time the market; the validation period
(2023-07 .. 2025-06) was mostly a bull market, and in a falling market the system has
nothing to say. Of v1's shorts, 5,479 of 8,000 fail discovery on the mean (longs 3,106);
64 reach gate 3, the best at p 0.009, short of BH. v2 gives shorts two routes: an
absolute short in a regime the new data describes, and a hedged short against BTC that
earns in a rising market.

- New data (`ingestion/extract_market.py`, DAG task `extract_market`, free and keyless):
  Deribit DVOL of BTC and ETH (daily candles from 2021-03-24), DefiLlama stablecoin
  circulation (daily from 2017-11), FRED VIXCLS, DGS10, SP500 (CSV without a key). Each
  record is extracted once, the first value seen; landing zones `deribit_dvol_1d`,
  `defillama_stablecoins_1d`, `fred_daily`; staging `stg_market__*`;
  `int_market__regime_daily` per decision day with what the 00:07 run has: DVOL of D-1,
  stablecoins of D-2, FRED as of three business days back (VIX shows up one or two days
  late; source note 148), BTC realized volatility of D-1. Unit test: rows after each
  cutoff change nothing.
- Features: factors as the day's centred cross-sectional ranks (`research.data`, plus the
  7-day premium): `rank_ret_7d` (reversal), `rank_ret_60d` (momentum), `rank_rv_30d` (low
  volatility), `rank_funding_7d`, `rank_premium_7d` (carry), `rank_beta_btc_30d` (betting
  against beta) and the coin's own `ret_60d` (time-series momentum); regime: `dvol_btc`,
  `dvol_btc_chg_7d`, `stablecoins_chg_30d`, `vix`, `vix_chg_7d`, `spx_ret_30d`,
  `dgs10_chg_30d`, `btc_rv_30d`. Thresholds as in v1 (pooled history before the month).
- Core universe, a filter on every v2 rule (not a quantile, no neighbours): turnover rank
  <= 50 and >= 180 days of history.
- Hedged sides `long_hedged` / `short_hedged`: the coin's trade plus the opposite BTCUSDT
  trade of beta_btc_30d (decision day, clipped to [0, 3]): the forward test's hedge. Per
  unit of the coin's notional: net and cost add up (gate 2 doubles the pair's costs), MAE
  adds up (a bound), MFE is the larger of two lower bounds; BTCUSDT itself and members
  without a beta have no hedged trade. A hedged rule takes no instrument decision (the
  hedge is its instrument); the log carries `hedge_ratio` per entry and the message says
  "SHORT + LONG BTCUSDT (beta)" with the ratio.
- Rules (`grammar.rules_v2`, 13,440): the 15 new features alone on the q10 / q20 / q80 /
  q90 tails, factor x regime pairs (7 x 13, v1 regime included) on the q20 / q80 tails,
  all on four sides; the new regime x the 26 v1 contract features on the q20 / q80 tails,
  long and short; horizons 1 / 3 / 7 / 14. Cumulative grammar 29,312; v1 rules keep their
  hashes and are not scored again. Gates and periods as in v1; the BH family is every rule
  of both versions that reached gate 3. A gate-3 rule without validation events stays in BH
  (p = 1) but out of the empirical-Bayes prior (the first v2 run had such rules).
- First run (2026-12-03, source note 148): 13,440 new rules -> gate 1: 3,289 -> gate 2: 213
  (BH family 538 with v1) -> gate 3: 58 -> gate 4: 30 -> gate 5: 9, the six v1 candidates and
  three new ones, all long and all market timing: `vix > q80 and turnover_z_30d < q20` (14
  d), `vix_chg_7d < q20 and premium_1d > q80` (7 d), `dvol_btc_chg_7d > q80 and
  rel_btc_ret_7d < q20` (14 d), each in the core universe. No short reaches BH (best p 0.009,
  0.005 needed). The core's hedged short averages -0.41 % per 7 days in discovery (the 2021
  alt season) and +0.44 % in validation: the fixed periods disagree on alts against BTC, so
  a short must hold in both regimes.
- Not in v2: vol targeting (a sizing rule, not an entry; the message's size from depth
  stays), Deribit skew (no free history), dollar index (FRED publishes it weekly).

## Grammar v3: shorts inside the alts-vs-BTC regime (pre-registered 2026-12-03)

Written and committed before v3's first run. The problem: a short of alts against BTC loses
in the 2021 alt season (discovery) and earns in 2023-2025 (validation), so gate 1 rejects
it over the whole discovery period. Options weighed by their multiple-testing price:
- rolling discovery (walk-forward selection): a short would qualify only once its window
  leaves 2021, so its out-of-sample record is mostly the validation period already seen; it
  re-tests ~14,600-29,000 rules under a new protocol (more for each window length tried)
  and bets on one regime persisting: rejected as a gate (a monitor at most);
- periods re-split by regime (interleaved blocks): re-scores everything on seen data, and
  adjacent blocks share their regime, so validation stops being another period: rejected;
- only a shadow log of near misses: free in BH but slow, and it adds to gate 6's
  multiplicity: not chosen;
- chosen: the regime as a rule condition, the protocol unchanged. Discovery contains
  2022 - 2023-06, when alts lagged BTC, so a regime-conditioned short is judged in both
  periods without its losing regime.

Fixed in advance:
- the feature `alts_beat_btc_60d` (research.engine.grammar_features): per decision day,
  the share of core members (turnover rank <= 50, >= 180 days of history), BTCUSDT
  excluded, whose `ret_60d` (to D-1) beats BTCUSDT's; null with fewer than 20 such members
  or without BTC's return. 60 days: an existing column of `int_um__features_daily`, a
  regime-length window, distinct from the coin-level 7 / 30-day relative returns;
- the rules, symmetric (not only "lagging alts -> short", which would be chosen after
  seeing validation): the regime alone on q10 / q20 / q80 / q90, and the regime x each of
  the 26 v1 contract features and the 7 factors on the q20 / q80 tails, on all four sides,
  horizons 1 / 3 / 7 / 14, within the core: (4 + 33 x 4) x 4 x 4 = 2,176 rules, each in the
  ledger; cumulative grammar 31,488;
- gate 1 also needs >= 60 decision days of the regime leg in discovery and in validation
  (counted from features only; `regime_days_disc` / `regime_days_val` in the record,
  reason `regime_days`); older rules are not affected (never re-scored);
- everything else as before: periods, gates 2-5, BH at 5 % over every rule of every
  version that reached gate 3 (a larger family raises the bar for all rules).
- First run (2026-12-03 12:31 UTC, `20261203T123156Z`, source note 149): 2,176 new rules ->
  gate 1: 465 (4 more stopped by `regime_days`) -> gate 2: 23, all long on lagging alts
  (`alts_beat_btc_60d < q20` with a falling coin) -> none past BH (best val p 0.18). Shorts:
  86 pass gate 1, none gate 2 (neighbours 67, concentration 12, year 7). Inside the
  lagging-alts regime the core's hedged short averages -0.37 % per 7 days in discovery:
  lagging alts revert against BTC, they do not keep bleeding; validation's +0.44 % is the
  period, not this regime. Family 561 (was 538): gate 3 55, placebo 28, Jaccard 8; the
  candidate `close_to_sma20 < q20 and btc_ret_30d > q80 -> long 7d` drops to BH q 0.051
  (val p 0.0053) and is no longer a survivor; registration is append-only, so its paper
  record continues and gate 6 decides. Ledger 31,536.

## Grammar v4: one short mechanism, its own forward clock (pre-registered 2026-12-04)

Written and committed before v4's first run (owner's decision of 2026-12-04). The ML model
and all nine candidates are long and bet on the market: in a falling market they fail
together. v4 is one independent bet, a short, so that its 183 days of gate 6 start now.
The ban on extending the grammar is lifted for this one mechanism only.

What the ledger already holds (31,488 records, 15,744 of them short, none past BH): 13,217
shorts stop at gate 1 (mean 10,723, MAE 1,503, events 990), 2,275 at gate 2 (neighbour
1,170, year 901, concentration 329), 126 reach gate 3 (best p 0.009). Funding, premium,
OI, L/S and the factor ranks were tested alone (q10 / q20 / q80 / q90) and in pairs (q20 /
q80) on both sides, with and without the BTC hedge; none is repeated, at any threshold.
The closest: `ret_7d > q80 / q90 -> short` loses 0.6-7.9 % per trade in discovery
(ordinary pumps keep going), and every short pair of a high `ret_7d` with funding, premium
or `ret_1d` fails gate 1 on the mean.

Mechanisms, chosen for a structure v1-v3 cannot express:
- rare extremes: `ret_7d > q99` or `> q99.5` alone. The far tail is outside v1-v3's grid
  (q95 at most) and is another population: blow-off tops, not ordinary momentum. q99.5 of
  the pooled discovery history is about +93 %, the "+100 %" of the idea, kept as a point-in-
  time quantile (an absolute level would not adapt to the market's volatility). Neighbours
  for gate 2 on an extreme grid: q98 / q99 / q99.5 / q99.9;
- a sequence of three states at once (v1-v3 combine at most two features): a pump
  (`ret_7d > q90 / q95`), a reversal that has begun (`ret_1d < q20 / q10`) and funding
  still overheated (`funding_1d > q80 / q90`: the last day's funding, new to the grammar;
  v1 has its 7-day mean and 30-day z). q80 of `funding_1d` is just above the 0.01 % per 8 h
  default, q90 about 4.5 times it. Neighbours on the usual tails.
- not chosen: a market-neutral basket (long the top, short the bottom of a factor rank).
  It is v2's rank tails with the BTC hedge replaced by the opposite tail, already priced
  (best gate-3 p 0.06 for `rank_funding_7d`, 0.10 for `rank_ret_7d`), and it needs
  portfolio labels and a new kind of candidate.

Fixed in advance:
- sides `short` and `short_hedged` (the v2 hedge: + BTCUSDT x beta_btc_30d), horizons 1 / 3 /
  7 / 14, no core filter (pumps happen outside the top 50; the universe is the top 100 by
  turnover, event costs from the book or the sqrt model as before): (2 + 2 x 2 x 2) x 2 x 4
  = 80 rules, each in the ledger; cumulative grammar 31,568;
- point-in-time history: `ret_7d`, `ret_1d`, `funding_1d` (`int_um__features_daily`, days
  <= D-1) from 2020-02-01, filled on more than 99.97 % of rows every year. Liquidations are
  not used (months of history only). Event counts from features alone (no label read),
  thresholds of the pooled discovery: q99 1,011 events on 429 days in discovery and 796 on
  350 in validation, q99.5 506 / 292 and 416 / 219, the sequences 116-751 events on 52-221
  days and 58-420 on 37-166: every rule can meet gate 1's 30 events on 15 days;
- gates 1-5 unchanged: periods, the 3x MAE p10 stop (a short after a +100 % pump can run
  further: if its p10 breaches the stop, it is not tradeable at 3x and fails, not rescued),
  the year check (the 2021 alt season is in discovery: a pump short must not lose there),
  2x costs, BH at 5 % over every rule of every version that reached gate 3, the placebo
  within (contract, month, BTC regime), Jaccard;
- concentration, decided for rare events: the 20 % share per contract and per day of the
  summed net is not relaxed. A short of pumps whose profit comes from a few unwinds (a FIGHT
  after +559 %) is a handful of trades, not a mechanism; q99's ~1,000 discovery events pass
  only when the profit spreads over coins and days;
- outcome: a survivor registers as a paper candidate the usual way (gates 6-7, its own
  trade-day count, Telegram, the Candidates tab, MCP). If nothing survives, it is recorded
  here and there is no second pass at shorts (no v5 re-slice of the same idea). The
  2027-06-30 checkpoint stands: no READY model or candidate by then, the project freezes as
  research.
- First run (2026-12-04 18:59 UTC, `20261204T185955Z`, source note 158): 80 new rules ->
  gate 1: 2 -> gate 2: 0; nothing reaches gate 3, the BH family stays 561 (gate 3 55,
  placebo 28, Jaccard 8, the same eight as before), no candidate registered; ledger 31,616.
  78 rules lose in discovery: the q99 pump short -1.5 / -4.1 / -9.6 / -11.5 % per trade at
  1 / 3 / 7 / 14 days (944 events on 403 days), q99.5 -2.0 .. -10.0 %, the hedged short
  about the same (-1.6 .. -10.2 %), the sequences -0.7 .. -13.0 %. The two that pass gate 1
  are 1-day shorts on the strictest sequences (`ret_1d < q10` and `funding_1d > q90`,
  +0.2 % on 200 events and +0.9 % on 139) and fail on their neighbours. The loss grows from
  v1's q80 / q90 to q99 and stays at q99.5: a pump keeps going for days to weeks, the reversal that has
  begun and funding still hot do not mark its top, and the BTC hedge does not change it
  (the loss is the coin's own move). On free data no short mechanism of another structure
  is left: per the decision, there is no second pass.

## Order of work

1. Book depth loaded; features of the new data in `int_um__features_daily` (or a
   sibling), with the D-2 rule and look-ahead tests.
2. Grammar, gates 1-5, ledger accounting; tests with planted signals (a rule the data
   is built to contain must pass, noise must not) and mutants on look-ahead and on the
   multiple-testing count. Done 2026-11-29 (above).
3. Registration and the daily gate 6/7 bookkeeping; Telegram; dashboard. Done 2026-11-29
   (above).
