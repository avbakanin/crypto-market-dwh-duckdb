# Forward test (stage 4), registered 2026-11-28

Stage 3 confirmed no signal version (`docs/signal_research.md`): `lgbm_hedged_h14` passed
the walk-forward protocol and failed on the holdout, which is now spent. The only honest
test left is the future: decisions logged before the prices they bet on exist. Code:
`signals/`; daily task `signals` in the DAG; results in `marts.fct_signal_log` and
`marts.mart_signal_performance`, the dashboard's "Signals (paper test)" tab and Telegram.

## Registered versions (`signals/registry.py`, seed rows with status `forward_test`)

| Version | Rules |
|---|---|
| `fwd_lgbm_hedged_h14` | `lgbm_hedged_h14` as it is: LightGBM scores of the long and short net return at 14 days, the best candidate with a score > 0 a day, no second position in a symbol, BTCUSDT hedge of beta_btc_30d (clipped to [0, 3]) times the notional |
| `fwd_lgbm_hedged_risk_h14` | the same scores and model; no short of a contract with < 180 days of history or turnover rank > 50; at most 10 open positions; both legs closed when the pick moves 15 % against the entry |

The risk rules answer the holdout's tail (shorts of new, illiquid listings squeezed by
hundreds of percent); their thresholds are round numbers set before the forward data, not
fitted on the holdout. Either version changes only as a new version with a new name.

## How a day is decided (`python -m signals.run`)

- **When:** the first DAG run after 00:00 UTC (00:07; 01:07 UTC+1), after `dbt build` and
  the DQ log check passed. Entry is the open of the 01:00 UTC candle, as in the labels.
- **Data:** the features of D (`int_um__features_daily`, days up to D-1) must be complete:
  100 members, every hour of D-1 (`hours_feature_day = 24`), BTCUSDT among them. At 00:07
  D-1 comes from the API tail (the archive publishes it later that morning); later builds
  replace it with the archive's numbers, so a logged decision is not recomputed, it is the
  record.
- **Model:** frozen per block. The first block starts 2026-11-29, the next ones on
  2027-01-01, 2027-07-01, ... (the research's half-years). A block's model trains on every
  member-day whose label exits 5 days before the block (the newest labels are late) with
  the research's features, targets and parameters, is written once to
  `data/signals/models/<key>_<block>.json` and never replaced; each decision carries its
  SHA-256. The first model was trained on 2026-11-28, before any forward data:
  `lgbm_h14_2026-11-29.json`, SHA-256 `ef26b803e3b7f51b63189e50db18b35d027502e1a80a8df495ab740e156eadf2`
  (223,790 member-days per side, decisions 2020-02-01 .. 2026-11-09). Its scores equal the
  research's own fit on the same rows (difference 0.0 on the real panel; note 141).
  A retrain of a block on a later warehouse is not the same model (window statistics differ
  by 1e-15 between builds and break exact rank ties; late archive metrics replace the API's;
  note 156): the file is the model. A fit takes ~12 s in the pipeline's container with
  0.9 GB peak (trial 2026-12-04), far inside the signals task's 20 minutes.
- **Training panel** (from the block of 2027-01-01): the training rows are written once
  before the model, to `<key>_<block>_train.parquet` beside it (decision date, symbol, the
  design's ranks and market features, `nl_h` / `ns_h`; ~224k rows, 11.8 MB, written in
  0.6 s), and the model is fitted from that file as read back; the model file records its
  SHA-256 as `train_panel_sha256`. `python -m signals.models --verify <block>` refits the
  model from the panel and must reproduce the model file's SHA-256 (in the pipeline's image:
  the LightGBM version is part of the result). The `signals` task runs the same check
  itself right after it trains a block's model, once the day's message is out (~13 s): a
  refit that differs, or a check that crashes, is a ❌ message, and the day's decisions
  stand (the model file is the record). The backup keeps the panel as write-once.
  `lgbm_h14_2026-11-29.json` predates this and has no panel: its fit cannot be reproduced
  (note 156), only its scores, which the log's top-5 recompute.
- **Log:** `data/signals/log/<D>.json`, one file per day with every version's decision
  (trade with symbol, side, hedge, stop and the top 5 candidates; no trade and why; or
  missed). Written once, before the entry; each file holds the SHA-256 of the previous
  day's file; days have no gaps from 2026-11-29. A day the pipeline did not decide before
  01:00 UTC is logged as missed by the next run (a later decision could see the entry
  price). `signals.journal.verify` checks the chain before every run, the dbt test
  `assert_signal_log_chain_intact` on every build, and each Telegram message quotes the
  day's hash (an outside, timestamped copy).
- **Telegram:** every message starts with "PAPER TEST" and carries the research numbers,
  the forward results so far, the data and DQ state and the log hash.
  A picked coin up more than 100 % in 7 days (`ret_7d`) or hedged above x2 BTC gets a
  `⚠️ context` line: text only, neither the models nor the log see it.

## Outcomes and results

`fct_signal_log` closes a trade once `fct_um_forward_returns` labels its horizon for the
pick and the hedge (about 16 days after the decision), with the labels' entry, exit,
funding and costs. The stop (risk version) uses the hourly candles: the first hour whose
low (long) or high (short) crosses the stop closes the pick at the stop price, or at that
hour's open when it gapped through, and the hedge at that hour's close; funding up to the
hour's open. `mart_signal_performance` per version: logged / missed / no-trade days,
open and closed trades, hit rate, mean net with a normal 95 % interval (a first look: it
ignores the overlap of 14-day holdings), excess over the day's random member, survival of
3x leverage, worst trade.

## Monitoring (`signals/monitor.py`)

Each morning, with the morning message (task `screener`), for both forward-test versions
and every candidate rule. The message gets one `📊 MONITOR` line; an alert goes out as a
separate `🚨 MONITOR` message only when it appears, and a `✅` one when it clears
(`data/signals/monitor/state.json`). The numbers are in `data/signals/monitor/status.json`,
`mart_monitor_{subjects,drift,alerts}` and the dashboard's Monitor tab. A failing monitor
puts its error in the line; the message still goes out, followed by a separate
`❌ crypto_pipeline: screener - MONITOR failed` alert (the task itself succeeds).

| Check | Measured | Alert |
|---|---|---|
| Calibration, forward test | closed trades' mean net against the model's mean score; Spearman of score and net (shown from 10 trades) | >= 30 closed and the 95 % interval of the mean net below 0 (normal: the overlap of 14-day trades makes it narrow, a reason to look; dropping the paper mark runs the block bootstrap) |
| Calibration, candidates | per decision day, the closed entries' mean net minus the expected net logged with them (the posterior mean of that day, `expected_net`, logged since 2026-12-03); t over the days | >= 20 closed days and t < -2 (a day's coins move together: the day is the unit, as in gate 6, which still kills at P < 0.2 on the prior or P < 0.05 on the forward record alone) |
| Drift | the daily median of each feature over the day's entries, against the model's training window (forward test: the 6 market features; ranks are uniform by construction) or the days the rule fired in discovery and validation together (candidates: its condition features and the market features; all days would differ by construction) | >= 20 decision days, a reference of >= 100 days, and >= 15 % of the days outside the reference's p1-p99 (2 % expected); PSI and KS are shown only |
| Lag | outcomes still open after the planned exit; the end of the 1-day labels | an outcome open > 4 days after its exit; 1-day labels ending > 4 days ago (14-day labels lag 16 days by design) |
| Missed | missed days of both logs | a new missed day of the candidates' log, once (the forward test's own message tells its missed days) |
| Backup | the last clean run of `python -m signals.backup` (`data/signals/monitor/backup.json`, written on the host by the Windows task) | older than 2 days, or none recorded (source note 155) |

The line ends with the warehouse disk's free space and the warehouse file's size; the
DAG's watchdog task alerts on the disk (source note 169).

**OPEN block** (`signals/positions.py`, from 2026-12-06), after the MONITOR line: the paper
positions held now (forward test from its log, candidates from `status.json`), marked to the
newest hourly close before costs and funding; those that exit today or tomorrow at 01:00
UTC; those whose worst hourly low (long) or high (short) since entry crossed the stop
(candidates: the rule's history MAE p10; the risk version: its 15 % stop). A reminder for
the trader, not an outcome: the outcomes are the labels.

Why not PSI as the alert: with 20 days and 10 bins its expected value without drift is
about (bins - 1) / days = 0.45, above the usual 0.25 line. Why one pooled reference for
the candidates: a rule fires on as few as ~30 validation days, whose p1-p99 is nearly the
min and max, outside ~7 % of the time without drift.

## Criteria to drop the paper mark

All of: running >= 183 days, >= 100 closed trades, and the 95 % interval of the mean net
per trade above 0 — checked with the research's block bootstrap (`research.stats`, blocks
of 14 days) before the mark is dropped, not only the mart's normal interval. Until then a
message is information, not a recommendation to trade.
