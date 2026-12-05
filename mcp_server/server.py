"""The MCP server: eight read-only tools over mcp_server.data (docs/mcp.md).

Local stdio only (Claude Desktop starts it: python -m mcp_server). A StoreError becomes
a tool error with its message; nothing here writes a file or opens the warehouse.
"""

from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp_types import ToolAnnotations

from mcp_server import data
from mcp_server.data import Store, StoreError

INSTRUCTIONS = """\
Read-only view of a personal crypto research pipeline (Binance USD-M perpetuals, daily
decisions at 00:07 UTC, entry 01:00 UTC). Nothing here is a confirmed trading signal:
the forward test is PAPER TEST, the hypothesis engine's rules are CANDIDATE, the
screener is CONTEXT. Say so when you relay them. Data comes from the newest mart export
(every 3 hours; `export.stale` = older than 4 hours) and the morning journals. A missing
key in a record means null. Returns and funding are fractions (0.05 = 5 %).
Start with `today`; `dq` for freshness; `symbol` for one coin; `rule` for one candidate;
`events` for the macro calendar (FOMC, CPI, NFP, option expiries) and what followed it;
`btc` for BTC alone: its state, ten years of what followed similar situations, leverage.
"""

READ_ONLY = ToolAnnotations(read_only_hint=True, idempotent_hint=True, open_world_hint=False)


def answer(call: Any, *args: Any) -> dict[str, Any]:
    try:
        return call(*args)
    except StoreError as exc:
        raise ToolError(str(exc)) from exc


def build_server(store: Store | None = None) -> MCPServer:
    store = store or Store()
    server = MCPServer("crypto-dwh", instructions=INSTRUCTIONS)

    @server.tool(annotations=READ_ONLY)
    def today(date: str | None = None) -> dict[str, Any]:
        """The morning of a decision day (YYYY-MM-DD, default the newest): the Telegram
        message (candidates, monitor, market context), forward-test decisions, and every
        candidate rule's entries in full."""
        return answer(data.today, store, date)

    @server.tool(annotations=READ_ONLY)
    def candidates() -> dict[str, Any]:
        """All candidate rules of the hypothesis engine with their paper record: state,
        posterior P(edge>0) and hit, history, realized results."""
        return answer(data.candidates, store)

    @server.tool(annotations=READ_ONLY)
    def rule(rule: str, entries: int = 30) -> dict[str, Any]:
        """One candidate rule by its 16-hex hash or a piece of its text (e.g. 'funding_7d'):
        record, definition and history at registration, instrument decision, newest
        entries (up to `entries`, max 200). Several matches return the list."""
        return answer(data.rule, store, rule, entries)

    @server.tool(annotations=READ_ONLY)
    def monitor() -> dict[str, Any]:
        """Monitoring of the paper test and the candidates: predicted vs realized per
        subject, alerts in force, most drifted features, forward-test results."""
        return answer(data.monitor, store)

    @server.tool(annotations=READ_ONLY)
    def dq() -> dict[str, Any]:
        """Freshness and data quality: export age, data as of, the newest dbt build's
        check counts, checks not passing (warn = a property of the source), coverage."""
        return answer(data.dq, store)

    @server.tool(annotations=READ_ONLY)
    def symbol(symbol: str, days: int = 30) -> dict[str, Any]:
        """One coin ('BTC' or 'BTCUSDT'): its last `days` decision days (max 120, newest
        first) as the morning runs saw them - close of D-1, returns, trend, volatility,
        funding, open interest, long/short, premium, book depth - plus its candidate
        entries and forward-test decisions."""
        return answer(data.symbol, store, symbol, days)

    @server.tool(annotations=READ_ONLY)
    def events(event_type: str | None = None, last: int = 10) -> dict[str, Any]:
        """The event calendar: US macro events (FOMC, CPI, NFP) and Deribit option expiries
        (OPEX). The next 45 days; per type (or only `event_type`) what usually followed for
        BTC and ETH - size of the move against ordinary days, direction with the median's
        interval, survival of 5x/10x positions, split by the 2-year yield's surprise, the
        FOMC decision, the expiry's size - and the `last` past events (max 50) with their
        outcome and reaction. Context, not a signal."""
        return answer(data.events, store, event_type, last)

    @server.tool(annotations=READ_ONLY)
    def btc(cadence: str = "1d", horizon: str | None = None) -> dict[str, Any]:
        """BTCUSDT alone (the BTC track): the newest daily and intraday features, and for a
        cadence ('1d': decisions at 00:07 UTC, horizons 1d/3d/7d/14d; '3h': every third
        hour, 4h/12h/24h; default the longest) what followed since 2015 - always long or
        short, the decisions in the quintile each feature is in now (mean, hit, the
        leverage 90 % survived), survival at 2-20x. Context, not a signal."""
        return answer(data.btc, store, cadence, horizon)

    return server
