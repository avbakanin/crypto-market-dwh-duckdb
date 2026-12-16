# crypto-market-dwh-duckdb

A personal trading-signal system built on a local, free data warehouse. Every night it
takes the 100 most traded Binance USD-M perpetuals, rebuilds their history from the
Binance archive and APIs, scores the closed day against six years of history, and sends
to Telegram what history says about today: side, horizon, stop and target, leverage
that survived, and position size the order book can take. Then it keeps score of its own
messages in an append-only, hash-chained log.

Binance archive + APIs → landing zone → DuckDB → dbt → Parquet → Streamlit, orchestrated
by Airflow, with a data quality layer that checks the data, the loads and itself. A
read-only MCP server lets Claude Desktop answer questions about the output. No orders
are placed: the owner trades, and AI plays no part in making signals.

> **Status: live, paper test.** The pipeline runs every 3 hours at :07 UTC and makes its
> daily decision at 00:07 UTC. **No signal is confirmed yet:** every message is marked
> PAPER TEST, CANDIDATE or CONTEXT until it passes criteria fixed in advance (≥ 183 days,
> ≥ 100 closed trades or ≥ 60 trade days, an interval above zero), at the earliest in
> late May 2027. This is the DuckDB port of
> [crypto-market-dwh](https://github.com/avbakanin/crypto-market-dwh) (Snowflake,
> archived), checked layer by layer against a Snowflake baseline
> ([docs/duckdb_vs_snowflake.md](docs/duckdb_vs_snowflake.md)).

**User guide** (Russian): what each message, tab and MCP tool means and how to act on
it: [docs/user_guide_ru.md](docs/user_guide_ru.md).

## What arrives each morning

Around 00:15 UTC, before the 01:00 UTC entry the results are scored from (abridged, the
real messages of 2026-12-04 and 2026-12-05; the 📅 EVENTS block as it will arrive on
2026-12-09):

```text
📝 PAPER TEST - signals of 2026-12-04 (entry 2026-12-04 01:00 UTC (02:00 UTC+1))
fwd_lgbm_hedged_risk_h14: LONG FIGHTUSDT + SHORT BTCUSDT x2.83 of its notional, hold 14 d
  (exit 2026-12-18 01:00 UTC), close both if FIGHTUSDT moves 15% against
log 2026-12-04.json sha256 …
Not a confirmed signal: paper until >= 183 days, >= 100 closed trades and a 95 % interval above 0.

🧪 CANDIDATE - tested rules in a paper record, not signals; entry 2026-12-05 01:00 UTC (02:00 UTC+1)
5 rules = one bet on a market rebound: LONG, 34 coins; the most traded - EVAAUSDT (#7, depth ±1 % $88k, <= $18k at 10 bps), …
  exit 2026-12-12 (7d), 2026-12-19 (14d) at 01:00 UTC
  size: <= $100k in all at equal weights over 34 coins, each <= 10 bps (thinnest OUSDT $3k)
• funding_7d > q80 and btc_ret_7d < q20 · 7d · CANDIDATE: P >0.99, hit ~61%, expected +5.1%; history 2,883 cases, mean +9.2%; stop MAE p10 -27% (<= 3x), target MFE +16%; 18 coins; forward 0 t.d.
• …

📊 MONITOR: forward h14 0 closed, risk_h14 0 closed · candidates 0 closed days · drift n/a (5/20 days)
  · outcomes on time · labels to 2026-12-02 · missed 1 fwd / 0 cand · no alerts

📅 EVENTS - context, not a signal
Today 19:00 UTC (20:00 UTC+1): FOMC rate decision
  BTC 2020-2026, n=56: move 4h ×2.5 of usual (median |4h| 1.3% vs 0.5%), 24h ×1.6
  24h: up 46%, median -0.1% [-1.8%; +0.9%]
  10x survived 24h: long 98% / short 93% (usual 97% / 98%)
  2y yield up (n=13): 24h median -3.4% [-5.3%; +0.9%], up 23%, move 4h ×3.1
  …

🔎 CONTEXT, not a signal - market of 2026-12-04 (data to 2026-12-03, 100 members)
Market: BTC below its 50-day SMA (-26%), BTC 7d -13%, members above SMA20 21%
Funding cold (shorts pay):
  EVAAUSDT (rank 7): funding z -4.9, OI 1d -46% 7d +162%, ret 7d +482%, top/global L/S 1.57/0.61
```

| Message | What it is |
|---|---|
| 📝 PAPER TEST | two frozen LightGBM versions (14-day hold, BTC hedge), registered 2026-11-28 and tested only on data that did not exist yet |
| 🧪 CANDIDATE | simple rules from the hypothesis engine that passed five gates on 2020–2025 history, now followed forward; rules that bet on the same coins arrive as one bet with one size |
| 📊 MONITOR | realized against promised, drift of the market against the history, late outcomes, missed days, free disk; 🚨 / ✅ go out separately when an alert appears or clears |
| ⏰ OPEN | the paper positions held now: what exits today and tomorrow, which crossed their stop since entry, marked to the last hourly close |
| 📅 EVENTS | only on days with a FOMC decision, CPI, payrolls or Deribit expiry today or tomorrow: how much bigger the move usually is, direction with its interval, survival of a 10x position, paper positions held through it |
| 🔎 CONTEXT | untested screens (funding extremes, open interest spikes, squeeze setups, top traders vs the crowd), one line per coin with the screens it meets |
| ₿ BTC | after every run (every 3 hours): BTC's state, its expected move per hold (4 h .. 14 d, FOMC / CPI included) and the leverage a long or short survives with 95 / 99 % probability (calibrated out of sample), and, in the day's first message, the most similar days before 2025-07 and what followed, past crashes when BTC falls hard, and how the logged leverage survived the holds closed since; no BTC rule has passed its gates; `btc_v3` (BTCUSDT liquidations) is tested on forward data only (docs/btc_track.md) |
| ❌ / ⚠️ | a failed task with its log tail; DQ warnings that grew; a late source; a dbt build over 15 minutes; the watchdog: runs that build nothing, a nearly full disk |

Every text sent is also kept in `data/telegram/outbox.jsonl`, with whether Telegram took it;
`python -m signals.outbox` prints the ones not read yet.

## Where it stands

- **Research** ([docs/signal_research.md](docs/signal_research.md)): a walk-forward
  protocol fixed before results, block bootstrap, Holm correction, placebo. One version
  passed (+3.4 % a trade, Holm p 0.012) and failed on the untouched holdout
  (2025-07 … 2026-11: +0.65 %, p 0.42). Nothing is fit to trade with leverage yet.
- **Forward test** ([docs/forward_test.md](docs/forward_test.md)): since 2026-11-29 two
  versions decide daily, before the entry, into a chained log whose hash goes to
  Telegram as an outside, timestamped copy. A missed day stays missed. The model is
  frozen per half-year block (2026-11-29, then every 1 January and 1 July); from 2027-01-01
  each block's training rows are kept beside its model, and the run that trains it refits
  the model from them and alerts if the refit differs.
- **Hypothesis engine** ([docs/hypothesis_engine.md](docs/hypothesis_engine.md)): 31,568
  rules of one to three features against their own historical quantiles (v4: one short
  mechanism on pumps, none survived), through
  discovery → robustness → validation with Benjamini–Hochberg → matched placebo → one
  rule per bet. 9 survive as candidates; a candidate becomes a signal only after gate 6
  (forward evidence: P(edge > 0) ≥ 0.95 both with the history and on the forward record
  alone) and the owner's confirmation. Every rule ever tried is counted in a
  hypothesis ledger.
- **Event calendar** ([docs/events.md](docs/events.md)): FOMC decisions, CPI and payrolls
  releases (FRED/ALFRED first vintages, so the outcome is what the release said) and
  Deribit expiries since 2020, with BTC/ETH reactions against ordinary weekdays. On event
  days the morning message says how much bigger the move usually is (FOMC ×2.5 in 4 hours)
  and whether a 10x position survived it; context, not a signal.

| Gate | Rules |
|---|---|
| grammar (v1–v4) | 31,568 |
| 1 discovery | 8,128 |
| 2 robustness | 561 |
| 3 validation (BH) | 55 |
| 4 matched placebo | 28 |
| 5 one per bet | 8 |
| registered (paper) | 9 |
| 6 ready / signal | 0 / 0 |

## Architecture

```mermaid
flowchart LR
    src["Binance archive<br/>data.binance.vision<br/>Binance APIs<br/>Deribit, DefiLlama, FRED"]
    ws["liquidations<br/>websocket service"]
    subgraph dag["Airflow DAG, every 3 h at :07 UTC"]
        direction TB
        ext["extract x8<br/>from high-water marks"] --> lz[("landing zone<br/>immutable batches")]
        lz --> load["load_raw<br/>transaction per batch,<br/>reconcile"]
        load --> build["source freshness,<br/>dbt build + tests,<br/>DQ log check"]
        build --> exp["export_marts"]
        build --> sig["signals 00:07<br/>forward test"]
        build --> scr["screener 00:07<br/>candidates, monitor,<br/>events, context"]
        sig & scr --> eng["hypothesis_engine<br/>weekly"]
    end
    subgraph wh["DuckDB file"]
        direction TB
        raw[("raw")] --> stg[("staging")] --> int[("intermediate<br/>universe, features,<br/>labels")] --> marts[("marts")]
        dq[("dq")]
    end
    journal[("data/signals<br/>chained logs")]
    subgraph out["Outputs"]
        direction TB
        dash["Streamlit dashboard"]
        mcp["MCP server<br/>Claude Desktop"]
        tg["Telegram"]
    end
    src --> ext
    ws --> lz
    dag <--> wh
    sig --> journal
    scr --> journal
    exp --> dash
    exp --> mcp
    journal --> mcp
    sig --> tg
    scr --> tg
```

- **Landing zone is the source of truth.** Extracts work from high-water marks kept in
  the landing zone, write immutable batches and their manifest last; the DuckDB file is a
  cache rebuilt from it at any time (`python -m ingestion.load_raw`, then `dbt build`).
- **Load** keeps a RAW journal of every record version with its lineage, one
  transaction per batch, reconciled against the manifest.
- **dbt** types and deduplicates in staging; builds a point-in-time universe (the top-100
  by turnover of days D-31 … D-2, delisted contracts included), stitches the archive with
  the API tail, and derives features (only what the 00:07 run of day D had) and labels
  (net of taker fee, square-root slippage and funding; MAE / MFE; delisting closes at the
  last price). Every test's findings go to the `dq` schema; every node is logged.
- **Signals** read the warehouse after the build; the dashboard and the MCP server read
  only the Parquet export and the logs (DuckDB has one writer).

### Data

| Source | Data |
|---|---|
| data.binance.vision | every `*USDT` perpetual since 2019-09 (933 contracts, delisted included): 1d and 1h candles, funding, open interest and long/short metrics, premium index, order book depth (from 2023), spot 1d candles |
| Binance APIs | the last 35 days of the same (the archive publishes a day late), contract list, liquidations (websocket service) |
| Deribit, DefiLlama, FRED | BTC implied volatility (DVOL), stablecoin supply, rates and VIX: the market regime |
| CoinMetrics Community | BTC on-chain: MVRV and realized price, exchange flows and supply, active addresses, hash rate (daily from 2013, read from day D-2) |
| FRED API (ALFRED), federalreserve.gov | CPI and payrolls releases as first published, their schedule, the fed funds target and the 2-year yield; FOMC dates (a seed): the event calendar |
| First study (23 coins) | spot candles, funding, open interest, long/short from the APIs, kept for the pumps marts |

## Screenshots

**Events:** the next 45 days, what usually followed each event type, the median price path
from -24 to +72 hours and every past event with its outcome.

![Events tab: the coming events and what followed past FOMC decisions](docs/images/dashboard_events.png)

**Signals (paper test):** results per version and every decision with its hedge, stop,
planned exit and outcome.

![Signals tab: forward-test results per version and the decision log](docs/images/dashboard_signals.png)

**Candidates:** the engine's funnel, then each candidate with its posterior, history and
forward record; below, calibration of the quoted hit probability and every entry.

![Candidates tab: the funnel of the hypothesis engine and the candidate rules](docs/images/dashboard_candidates.png)

**Monitor:** alerts in force, promised against realized per model and rule, drift of the
decision days.

![Monitor tab: alerts and calibration per subject](docs/images/dashboard_monitor.png)

**Data quality:** the newest build's checks, how far each dataset reaches (the signal
system's first, then the first study's), and the checks that need a look.

![Data quality tab: checks of the newest build, coverage and warn findings](docs/images/dashboard_quality.png)

**Airflow:** every task green; pink is a skip (exit code 99: an extract with nothing new,
or a morning task outside the 00:07 run).

![Airflow overview of the crypto_pipeline DAG](docs/images/airflow_dag.png)

**Telegram alert:** a failed stop test with the row count and the query that shows the
offending row (taken on the Snowflake original, hence `CRYPTO_DWH.DQ` and port 8080; the
port sends the same message).

<img src="docs/images/telegram_alert.png" alt="Telegram alert for a failed dbt build" width="420">

**Telegram, the morning messages** (2026-12-05): the paper test's two model versions with
their hedges, exits and research record; then the candidates (five rules that fired on the
same coins, sent as one bet with its exits and size), the monitor's line and the market
context.

<img src="docs/images/telegram_paper_test.png" alt="PAPER TEST message: the model's picks of the day" width="580">

<img src="docs/images/telegram_candidates.png" alt="CANDIDATE, MONITOR and CONTEXT message" width="580">

## The first study: pumps

The project started with one question: what happens to volume, open interest and funding
in the 24 hours around a rise of 5 % or more in one hour? On a year of hourly data for 23
liquid coins ([docs/findings.md](docs/findings.md)): a third of pumps are market moves;
volume leaves a footprint about three hours before (1.56× its weekly mean against 0.70×);
there is no follow-through after the pump hour (+24 h median excess +0.20 %, CI −2.15 % …
+2.09 %); as a predictor the footprint gives more than 99 % false alarms. The Pumps and
Profile ±24 h tabs show it, still updated every run:

![Pumps tab: counters and the timeline of episodes](docs/images/dashboard_pumps.png)

![One pump episode hour by hour](docs/images/dashboard_event.png)

![Profile tab: median price around pumps against ordinary hours](docs/images/dashboard_profile.png)

## Data quality

Reports: [docs/data_quality_report.md](docs/data_quality_report.md) (the first study)
and the source notes ([docs/source_notes.md](docs/source_notes.md)): each observation
about Binance, DuckDB, dbt, Airflow and Docker with its evidence.

- **Stop vs warn:** stop tests guard what breaks a model or a label (keys, NULLs, OHLC,
  the chain of the signal log, the universe's size); warn tests describe the source and
  keep their rows as findings: member-days the archive never published, archive vs API
  disagreements, spot pairs whose price does not match the contract, irregular funding
  steps (interval changes, skipped settlements, listing gaps).
- **No look-ahead:** a test that future rows change nothing, and mutants on every lag.
- **The checks are checked:** a dbt hook logs every run, a reconciliation test proves
  the log matches the findings tables, and tests that guard money or data were broken on
  purpose before they were trusted.
- **Found in real APIs:** a funding settlement skipped for 20 of 21 contracts, open
  interest that disappears after 30 days, rounded long/short shares, a contract quoted
  per 1 000 coins, archive and API numbers for the same hour that disagree.

## Stack

| Layer | Tools |
|---|---|
| Ingestion | Python 3.12, `requests`, `websockets`, `pyarrow` |
| Warehouse | DuckDB 2.0.1, one local file |
| Transformation and tests | dbt Core 1.12.7, dbt-duckdb 1.11.1, dbt_utils |
| Research and signals | LightGBM 4.7, NumPy, SciPy, pandas |
| Orchestration and alerts | Airflow 3.4.0 (LocalExecutor) in Docker Compose, Telegram bot, healthchecks.io |
| Dashboard | Streamlit 1.67, DuckDB, Altair |
| Questions in plain language | MCP 2.3 (stdio, read-only), Claude Desktop |
| Quality of the code | pytest (874 tests + 90 DAG and alert tests), dbt unit tests, mutation testing, ruff, pyright |

## Run it

**Prerequisites.** Docker Desktop with about 6 GB of memory for WSL. No paid APIs: the
warehouse is a local file; the one account is a free FRED API key for the event calendar.

1. Copy [.env.example](.env.example) to `.env` and fill it in (it says what each value is).
2. From the repo root:

```powershell
docker compose --profile tools --profile dashboard build
docker compose up -d
docker compose --profile dashboard up -d dashboard
```

3. Fill the landing zone with the archive once (hours; it writes a marker the daily runs
   respect): `docker compose run --rm project python -m ingestion.extract_archive --backfill`.
4. In the Airflow UI at http://127.0.0.1:8090 unpause `crypto_pipeline`. Each run
   extracts what is new, loads, builds, tests and exports; the 00:07 UTC run also decides
   the day. The dashboard is at http://127.0.0.1:8502 (EN / RU switch at the top;
   http://127.0.0.1:8502/?lang=ru opens it in Russian).
5. Schedule the backup daily (Windows Task Scheduler, the local `.venv`):
   `python -m signals.backup` copies `data/signals` and `data/research`, which nothing can
   rebuild, to OneDrive; logs and models are copied once and never overwritten, the
   append-only files only when they extend their copy. The monitor alerts when the backup
   is older than 2 days.

Manual commands (`docker compose run --rm project ...`) only between DAG runs: DuckDB
allows one writer. After a change to `ingestion/` or `dbt/`, rebuild the image and run
`docker compose up -d`: the code is baked into it.

**MCP server** (Claude Desktop, local `.venv` only): [docs/mcp.md](docs/mcp.md).

**Research tools:** `python -m research.event_study "<query>" --side long|short` (the
history of one situation), the weekly engine `python -m research.engine`.

## Checks

```powershell
pip install -r requirements-dev.txt
ruff check .; ruff format --check .; pyright; python -m pytest -q
docker build --target test -t crypto-market-dwh-duckdb:test .; docker run --rm crypto-market-dwh-duckdb:test
docker run --rm --entrypoint python crypto-market-dwh-duckdb:test -m pytest -q tests_airflow
```

The test image runs the same suite on Linux; the last command runs the DAG and alert tests
with Airflow's own interpreter.

- **Against Snowflake:** `python -m analysis.compare_baseline` and
  `python -m analysis.compare_export` (the first study's layers and marts against the
  baseline on the same input).
- **Determinism:** two full `dbt build` runs on the same RAW give equal fingerprints for
  every table except the append-only DQ journals (source note 127).
- **Incremental = full:** the incremental hourly models were checked against a full
  rebuild: 0 differing rows. The labels are checked once a month, read-only, between DAG
  runs: `python -m research.check_labels` (exit 1 on any differing row).
- **Frozen models:** `python -m signals.models --verify <block>` refits a block's model from
  its saved training panel and must reproduce the model file byte for byte (in the
  pipeline's image; blocks from 2027-01-01).

## Repository

| Path | What |
|---|---|
| [ingestion/](ingestion/) | Binance archive and API clients, market-regime sources, macro calendar (FRED API), liquidations collector, landing zone batches, loader, export |
| [dbt/](dbt/) | staging, intermediate (universe, features, labels, structure, regime, macro events), marts (incl. the event calendar), DQ, tests, macros |
| [dags/](dags/) | the pipeline DAG and the alerting package |
| [research/](research/) | walk-forward protocol, placebo, guarded holdout, event study, hypothesis engine (grammar, gates), instruments, ledger |
| [signals/](signals/) | forward test (registry, frozen models, chained log), candidates (gates 6–7), screener, monitor, Telegram messages |
| [mcp_server/](mcp_server/) | read-only MCP server: today, candidates, rule, monitor, dq, symbol, events |
| [dashboard/](dashboard/) | Streamlit app and its data layer |
| [config/](config/) | first-study symbols, universe exclusions, signal definitions, candidate promotions (the owner's confirmations), FOMC meetings |
| [analysis/](analysis/) | the first study's findings; comparisons with the Snowflake baseline |
| [tests/](tests/), [tests_airflow/](tests_airflow/) | Python tests; DAG and alert tests |
| [docs/](docs/) | user guide, design of each stage, findings, data quality, source notes, port checks |

## Footprint

A regular run takes 12–20 minutes, most of it the archive download (up to 11 minutes)
and the dbt build (3–8 minutes, incremental hourly models). The landing zone (the source of truth) is about
19 GB, the warehouse file about 14 GB and a cache; `data/signals` (logs, frozen models and
their training panels, ~12 MB a block) and `data/research` are not, and are backed up daily.
