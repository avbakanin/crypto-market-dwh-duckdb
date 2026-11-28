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
  history allows, market regime. A few thousand rules; the count is the grammar's size,
  not the number of runs.
- A rule is frozen by its definition's hash; a new grammar version adds rules, it never
  re-scores old ones as new. The hypothesis ledger counts the cumulative grammar.
- Labels: `fct_um_forward_returns` (net of taker fee, slippage, funding; MAE / MFE).
  Slippage from book depth where it exists, the sqrt model before.

## Gates

| # | Gate | Data | Kind | Passes when |
|---|---|---|---|---|
| 1 | Discovery | 2020-01 .. 2023-06 | filter | events >= 30 on >= 15 distinct days; mean net > 0; MAE p90 above the leverage stop |
| 2 | Robustness | same | filter | neighbouring thresholds keep the sign (a plateau, not a peak); every year of the period non-negative or too few events; no single contract or day > 20 % of the profit; still > 0 at 2x costs |
| 3 | Validation | 2023-07 .. 2025-06 | evidence | mean net > 0 with a block bootstrap by date (events cluster on days: effective N is days, not events); Benjamini-Hochberg over every rule that reached gate 3, cumulative across grammar versions |
| 4 | Matched placebo | 2020 .. 2025-06 | evidence | beats random entries of the same contracts, months and market regime (the existing placebo protocol), not just zero |
| 5 | De-duplication | - | filter | among survivors whose event sets overlap (Jaccard > 0.5) only the best is kept: correlated rules are one bet |
| 6 | Forward paper | from registration | evidence | sequential: promoted after >= 100 closed trades and >= 183 days with P(mean > 0) >= 0.95; killed early when P(mean > 0) < 0.2 after >= 30 trades |
| 7 | Live monitoring | rolling | evidence | demoted when the rolling 90-day posterior falls below 0.5 or calibration breaks |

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
  and MAE p90; "CANDIDATE" until gate 6 is passed. Promotion to "SIGNAL" needs the
  owner's confirmation.
- Tables: `research` results in `data/research/`, the journal in `data/signals/`
  (not a cache, backed up), dbt staging and marts over both, a dashboard tab with the
  funnel (rules per gate) and calibration.

## What the owner receives

The owner trades; the system finds situations, matches today's contracts to them
after the daily close and reports what history says. No orders.

- Entry message (rules past gate 5): contract, situation (the rule in words), side,
  horizon; historical cases, hit rate, median and mean net return; MAE p90 (the
  leverage that would have survived, a stop beyond it) and MFE median (a target);
  book depth at +-1 % and the position size that keeps slippage small; the probability
  after corrections; CANDIDATE or SIGNAL.
- The daily screener (untested situations) gets the same history per line: cases,
  median net return, hit rate, MAE p90, marked "untested".
- Trader's tools: stop and target from MAE / MFE, leverage survival, size from
  volatility and depth, holding horizon. Classic indicators (RSI, breakouts, distance
  from moving averages) enter the grammar as features, tested like any other.
- Daily bars only: one entry decision a day (01:00 UTC), holds of 1-14 days.

## Order of work

1. Book depth loaded; features of the new data in `int_um__features_daily` (or a
   sibling), with the D-2 rule and look-ahead tests.
2. Grammar, gates 1-5, ledger accounting; tests with planted signals (a rule the data
   is built to contain must pass, noise must not) and mutants on look-ahead and on the
   multiple-testing count.
3. Registration and the daily gate 6/7 bookkeeping; Telegram; dashboard.
