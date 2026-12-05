# MCP server (stage 5)

A local, read-only [MCP](https://modelcontextprotocol.io) server, so a Claude client on
this PC can answer questions about the pipeline's output: "what came in this morning",
"how is rule X doing", "show FIGHTUSDT's last two weeks", "is the data fresh". AI plays no
part in making signals; this only reads what the pipeline already wrote.

## What it reads

| Source | What |
|---|---|
| `data/marts/<export_id>/` | the newest complete export (`_manifest.json` written last), loaded into an in-memory DuckDB with the dashboard's loader (`dashboard/data.py`): manifest and row counts checked, file access off after loading |
| `data/signals/screener/<D>.txt` | the morning Telegram message (CANDIDATE, MONITOR, CONTEXT) |
| `data/signals/log/<D>.json` | forward-test decisions of the day |
| `data/signals/candidates/{log/<D>.json, registry.jsonl, instruments.jsonl}` | candidate entries, rule definitions, instrument decisions |

It never opens `warehouse/*.duckdb` (the pipeline holds it while writing) and never
writes. A newer export is picked up on the next call. An export that is newest but broken
is an error, not a silent fall-back to older data.

`marts.mart_symbol_recent` exists for it: the last 120 decision days of the top-100
members (~12 000 rows), per (decision day D, member) the features the morning run of D
saw, premium, book depth and the close of D-1.

## Tools

No tool accepts SQL; every query is fixed with bound parameters.

| Tool | Arguments | Answer |
|---|---|---|
| `today` | `date` (YYYY-MM-DD, default the newest journal) | morning message, forward decisions, every candidate's entries in full, export freshness |
| `candidates` | – | all candidate rules with state, posterior, history, realized (`mart_candidate_status`) |
| `rule` | `rule` (16-hex hash or a piece of the text), `entries` (≤ 200) | one rule: record, definition and history at registration, instrument decision, newest entries; several matches return the list |
| `monitor` | – | monitor subjects, alerts in force, most drifted features, forward-test results |
| `dq` | – | export age, data as of, newest full build's check counts, checks of that build not passing, dataset coverage |
| `symbol` | `symbol` (`BTC` or `BTCUSDT`), `days` (≤ 120) | the coin's recent days newest first, its candidate entries, forward decisions where it is the pick or the hedge |
| `events` | `event_type` (FOMC, CPI, NFP, OPEX; default all), `last` (≤ 50) | the next 45 days; per type what followed for BTC and ETH (size against ordinary days, direction with the median's interval, survival of 5x/10x, surprise groups); the newest past events with outcome and reaction (`docs/events.md`) |
| `btc` | `cadence` (`1d` or `3h`), `horizon` (1d/3d/7d/14d or 4h/12h/24h; default the longest) | BTC alone (`docs/btc_track.md`): the newest daily and intraday features, always long / short, the decisions in the quintile each feature is in now (mean, hit, the leverage 90 % survived), survival at 2-20x |

Answers are JSON. A null is left out of a record (missing key = null); floats carry 6
significant digits; returns and funding are fractions. Typical answer: 4–9 KB.

## Running

Only in the local `.venv`: `mcp` is in `requirements-dev.txt`, never in the pipeline
image. stdio transport; the client starts the process.

Claude Desktop (`%APPDATA%\Claude\claude_desktop_config.json`, restart Desktop after the
change):

```json
{
  "mcpServers": {
    "crypto-dwh": {
      "command": "C:\\Users\\Aleksey\\projects\\crypto-market-dwh-duckdb\\.venv\\Scripts\\python.exe",
      "args": ["-m", "mcp_server"],
      "env": { "PYTHONPATH": "C:\\Users\\Aleksey\\projects\\crypto-market-dwh-duckdb" }
    }
  }
}
```

Claude Code, only on demand and only for this user (no `.mcp.json` in the repo, so the
tool list does not cost tokens in every session):
`claude mcp add crypto-dwh --scope local -e PYTHONPATH=<repo> -- <repo>\.venv\Scripts\python.exe -m mcp_server`.

## Tests

`tests/test_mcp_server.py`: every tool on a fixture export and fixture journals (newest
day, given day, missing journals, rule matching, a table missing from an older export, a
check gone from the project, a newer export picked up, a broken export refused, no file
access from queries) and a smoke test through the SDK's in-memory client (eight read-only
tools, no SQL parameter, errors as tool errors). dbt: `mart_symbol_recent` unique on
(decision_date, symbol) and a unit test of the 120-day window and the D-1 close.
