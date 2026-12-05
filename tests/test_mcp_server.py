"""The MCP server (mcp_server/): answers from a fixture export and fixture journals, and a
smoke test through an in-memory MCP client."""

from __future__ import annotations

import json
import math
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import anyio
import pandas as pd
import pytest
from mcp.client import Client

from mcp_server import data
from mcp_server.data import Store, StoreError, jsonable
from mcp_server.server import build_server
from tests.factories import (
    EXPORTED_AT,
    _check,
    make_btc_risk_rows,
    make_btc_rows,
    make_mart_rows,
    write_mart_export,
)

H1 = "1111111111111111"  # funding rule, entries
H2 = "2222222222222222"  # funding rule too, no entries
H3 = "3333333333333333"  # breadth rule, only in the registry


def candidate_row(rule_hash: str, text: str, registered: str) -> dict[str, Any]:
    return {
        "rule_hash": rule_hash,
        "rule_text": text,
        "side": "long",
        "horizon_days": 7,
        "registered_on": date.fromisoformat(registered),
        "state": "candidate",
        "post_p_edge": 0.99,
        "realized_mean_net": None,
    }


def entry(day: str, rule_hash: str, text: str, symbol: str, net: float | None = None):
    return {
        "decision_date": date.fromisoformat(day),
        "rule_hash": rule_hash,
        "rule_text": text,
        "symbol": symbol,
        "side": "long",
        "horizon_days": 7,
        "is_closed": net is not None,
        "p_edge": 0.99,
        "p_hit": 0.6,
        "net_return": net,
    }


def symbol_day(day: str, symbol: str, rank: int) -> dict[str, Any]:
    d = date.fromisoformat(day)
    return {
        "decision_date": d,
        "feature_date": d - timedelta(days=1),
        "symbol": symbol,
        "turnover_rank": rank,
        "close_price": 1.5,
        "ret_7d": 0.1234567891,
        "funding_7d": 0.0001,
        "premium_1d": None,
    }


def mart_rows() -> dict[str, list[dict[str, Any]]]:
    rows = make_mart_rows()
    # A check gone from the project: its last result, a failure in the older build b1.
    gone = _check("b1", "2026-11-23 21:08", "build", "gone_check", "fail", is_latest=True)
    rows["dq_check_results"].append(gone)
    f1, f2 = "funding_7d > q80 and btc_ret_7d < q20 -> long 7d", "funding_1d > q80 -> long 7d"
    rows["mart_candidate_status"] = [
        candidate_row(H2, f2, "2026-11-30"),
        candidate_row(H1, f1, "2026-11-29"),
    ]
    rows["fct_candidate_entries"] = [
        entry("2026-12-01", H1, f1, "AAAUSDT", 0.05),
        entry("2026-12-02", H1, f1, "AAAUSDT"),
        entry("2026-12-02", H1, f1, "BBBUSDT"),
        entry("2026-12-03", H1, f1, "BBBUSDT"),
    ]
    rows["fct_signal_log"] = [
        {"decision_date": date(2026, 12, 2), "version": "v1", "status": "trade",
         "symbol": "AAAUSDT", "side": "long", "hedge_symbol": "BTCUSDT", "hedge_side": "short",
         "hedge_ratio": 1.5},
        {"decision_date": date(2026, 12, 3), "version": "v1", "status": "trade",
         "symbol": "CCCUSDT", "side": "long", "hedge_symbol": "BTCUSDT", "hedge_side": "short"},
    ]  # fmt: skip
    rows["mart_signal_performance"] = [{"version": "v1", "trades": 2, "closed_trades": 0}]
    rows["mart_monitor_subjects"] = [
        {"as_of": date(2026, 12, 3), "stream": "forward", "subject": "v1",
         "subject_text": "v1", "missed_days": 1, "last_missed": date(2026, 11, 29)},
    ]  # fmt: skip
    rows["mart_monitor_drift"] = [
        {"stream": "candidate", "subject": H1, "subject_text": f1, "feature": f"x{i}",
         "reference": "history", "out_share": i / 100, "is_alert": False}
        for i in range(12)
    ]  # fmt: skip
    rows["mart_monitor_alerts"] = []
    rows["mart_symbol_recent"] = [
        symbol_day(day, sym, rank)
        for day in ("2026-12-01", "2026-12-02", "2026-12-03")
        for sym, rank in (("AAAUSDT", 5), ("BTCUSDT", 1))
    ]
    now = datetime.now(UTC)
    rows["fct_market_events"] = [
        {"event_id": f"FOMC-{k}", "event_type": "FOMC",
         "event_time_utc": now - timedelta(30 * k), "outcome_text": f"hold {k}"}
        for k in (1, 2, 3)
    ] + [
        {"event_id": "CPI-next", "event_type": "CPI", "event_time_utc": now + timedelta(2)}
    ]  # fmt: skip
    rows["fct_market_event_windows"] = [
        {"event_id": "FOMC-1", "symbol": s, "window_kind": "event", "ret_24h": r}
        for s, r in (("BTCUSDT", -0.02), ("ETHUSDT", -0.03))
    ]
    rows["fct_market_event_path"] = []
    rows["mart_market_event_summary"] = [
        {"event_type": "FOMC", "grouping": g, "group_value": v, "symbol": "BTCUSDT",
         "n_events": 56, "ratio_abs_ret_4h": 2.5}
        for g, v in (("yields", "yields_up"), ("all", "all"))
    ]  # fmt: skip
    return rows


def write(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = payload if isinstance(payload, str) else json.dumps(payload)
    path.write_bytes(text.encode("utf-8"))


def write_journals(signals: Path) -> None:
    write(signals / "screener" / "2026-12-02.txt", "old morning")
    write(signals / "screener" / "2026-12-03.txt", "🧪 CANDIDATE morning\n📊 MONITOR: ok")
    write(
        signals / "log" / "2026-12-03.json",
        {
            "decision_date": "2026-12-03",
            "context": {"members": 100},
            "decisions": [
                {"version": "v1", "status": "trade", "symbol": "CCCUSDT", "side": "long",
                 "hedge_symbol": "BTCUSDT", "hedge_ratio": 2.5, "exit_time": "2026-12-17T01:00",
                 "top_candidates": [{"symbol": "X"}]},
                {"version": "v2", "status": "missed", "reason": "late"},
            ],
        },
    )  # fmt: skip
    write(
        signals / "candidates" / "log" / "2026-12-03.json",
        {
            "decision_date": "2026-12-03",
            "entry_time": "2026-12-03T01:00:00+00:00",
            "rules": [
                {"hash": H1, "p_edge": 0.99, "expected_net": 0.05,
                 "entries": [{"symbol": "BBBUSDT", "turnover_rank": 9}]},
                {"hash": H2, "entries": []},
            ],
        },
    )  # fmt: skip
    registry = [
        {"hash": H1, "text": "funding_7d > q80 and btc_ret_7d < q20 -> long 7d",
         "registered_on": "2026-11-29", "definition": {"side": "long"},
         "history": {"events": 100}, "run_id": "r1"},
        {"hash": H2, "text": "funding_1d > q80 -> long 7d", "registered_on": "2026-11-30"},
        {"hash": H3, "text": "breadth_above_sma20 < q20 -> long 14d",
         "registered_on": "2026-12-01"},
    ]  # fmt: skip
    write(signals / "candidates" / "registry.jsonl", "\n".join(map(json.dumps, registry)) + "\n")
    decision = {
        "hash": H1, "instrument": "rule", "decided_on": "2026-12-03",
        "comparison": {"btc": {"mean_net": 0.02, "hit_rate": 0.6, "qualifies": False,
                               "depth_median": 1e8}},
    }  # fmt: skip
    write(signals / "candidates" / "instruments.jsonl", json.dumps(decision) + "\n")


@pytest.fixture
def root(tmp_path: Path) -> Path:
    write_mart_export(tmp_path / "data" / "marts", rows=mart_rows())
    write_journals(tmp_path / "data" / "signals")
    return tmp_path


@pytest.fixture
def store(root: Path):
    s = Store(root)
    yield s
    s.close()


# --- JSON ---------------------------------------------------------------------------------


def test_jsonable_shortens_numbers_and_drops_nulls() -> None:
    value = {
        "d": Decimal("0.123456789"),
        "nan": math.nan,
        "nat": pd.NaT,
        "none": None,
        "day": pd.Timestamp("2026-12-03"),  # a DATE column after pandas
        "hour": pd.Timestamp("2026-12-03 05:00"),
        "aware": datetime(2026, 12, 3, 7, 14, tzinfo=UTC).astimezone(),
        "list": [1, None, 2.0000001],
    }
    assert jsonable(value) == {
        "d": 0.123457,
        "day": "2026-12-03",
        "hour": "2026-12-03T05:00:00",
        "aware": "2026-12-03T07:14:00+00:00",
        "list": [1, None, 2.0],
    }


# --- today --------------------------------------------------------------------------------


def test_today_defaults_to_the_newest_journal(store: Store) -> None:
    answer = data.today(store)
    assert answer["date"] == "2026-12-03"
    assert answer["morning_message"].startswith("🧪 CANDIDATE")
    v1, v2 = answer["forward"]["decisions"]
    assert v1 == {
        "version": "v1", "status": "trade", "symbol": "CCCUSDT", "side": "long",
        "hedge_symbol": "BTCUSDT", "hedge_ratio": 2.5, "exit_time": "2026-12-17T01:00",
    }  # fmt: skip
    assert v2 == {"version": "v2", "status": "missed", "reason": "late"}
    assert answer["candidates"]["with_entries"] == [
        {"hash": H1, "text": "funding_7d > q80 and btc_ret_7d < q20 -> long 7d",
         "p_edge": 0.99, "expected_net": 0.05, "symbols": ["BBBUSDT"]}
    ]  # fmt: skip
    assert answer["candidates"]["without_entries"] == 1
    assert answer["export"]["export_id"] == "20261124T091028Z"
    assert answer["export"]["stale"] is True


def test_today_for_a_given_day_and_its_errors(store: Store) -> None:
    old = data.today(store, "2026-12-02")
    assert old["morning_message"] == "old morning"
    assert "forward" not in old and "candidates" not in old  # no journals that day
    with pytest.raises(StoreError, match="No journal for 2026-12-04"):
        data.today(store, "2026-12-04")
    with pytest.raises(StoreError, match="Not a date"):
        data.today(store, "yesterday")


def test_today_answers_from_the_journals_without_an_export(tmp_path: Path) -> None:
    write_journals(tmp_path / "data" / "signals")
    answer = data.today(Store(tmp_path))
    assert answer["date"] == "2026-12-03"
    assert answer["export"].startswith("No complete mart export")


# --- candidates and rule ------------------------------------------------------------------


def test_candidates_lists_the_rules_in_registration_order(store: Store) -> None:
    rules = data.candidates(store)["rules"]
    assert [r["rule_hash"] for r in rules] == [H1, H2]
    assert rules[0]["registered_on"] == "2026-11-29"
    assert "realized_mean_net" not in rules[0]  # null left out


def test_candidates_without_the_table_says_so(root: Path) -> None:
    rows = mart_rows()
    del rows["mart_candidate_status"]
    write_mart_export(root / "data" / "marts", "20261125T000000Z", EXPORTED_AT, rows)
    answer = data.candidates(Store(root))
    assert answer["rules"] == []
    assert answer["note"] == "mart_candidate_status is not in export 20261125T000000Z"


def test_rule_by_hash_has_record_definition_instrument_and_newest_entries(store: Store) -> None:
    answer = data.rule(store, H1, entries=2)
    assert answer["text"].startswith("funding_7d")
    assert answer["status"]["state"] == "candidate"
    assert answer["registered"] == {
        "registered_on": "2026-11-29", "definition": {"side": "long"}, "history": {"events": 100}
    }  # fmt: skip
    assert answer["instrument"] == {
        "instrument": "rule", "decided_on": "2026-12-03",
        "compared": {"btc": {"mean_net": 0.02, "hit_rate": 0.6, "qualifies": False}},
    }  # fmt: skip
    assert [(e["decision_date"], e["symbol"]) for e in answer["entries"]] == [
        ("2026-12-03", "BBBUSDT"),
        ("2026-12-02", "AAAUSDT"),
    ]
    assert "rule_hash" not in answer["entries"][0]


def test_rule_by_text_matches_a_piece_or_lists_the_matches(store: Store) -> None:
    assert data.rule(store, "BTC_RET_7D")["hash"] == H1
    assert data.rule(store, "funding") == {
        "matches": [
            {"hash": H1, "text": "funding_7d > q80 and btc_ret_7d < q20 -> long 7d"},
            {"hash": H2, "text": "funding_1d > q80 -> long 7d"},
        ]
    }
    only_registered = data.rule(store, H3)  # registered, not yet in the export
    assert "status" not in only_registered and only_registered["entries"] == []
    for query in ("", "no such rule", "ffffffffffffffff"):
        with pytest.raises(StoreError, match="No candidate rule matches"):
            data.rule(store, query)


# --- monitor and dq -----------------------------------------------------------------------


def test_monitor_shows_the_most_drifted_without_alerts(store: Store) -> None:
    answer = data.monitor(store)
    assert answer["subjects"][0]["last_missed"] == "2026-11-29"
    assert answer["alerts"] == []
    assert [r["feature"] for r in answer["drift_top"]] == [f"x{i}" for i in range(11, 1, -1)]
    assert answer["forward_performance"][0]["trades"] == 2


def test_dq_lists_only_problems_of_the_newest_build(store: Store) -> None:
    answer = data.dq(store)
    assert answer["data_as_of"] == "2026-11-24T08:00:00+00:00"
    assert answer["latest_build"]["failed"] == 1
    labels = {r["check_label"]: r["status"] for r in answer["not_passing"]}
    assert labels["accepted_values_interval"] == "fail"
    assert labels["dq_volume_anomaly"] == "warn"
    assert "pass" not in labels.values()
    assert "gone_check" not in labels  # gone from the project, failed in b1
    scopes = {r["dataset"]: r["scope"] for r in answer["coverage"]}
    assert scopes["um_archive_klines_1d"] == "signal system"
    assert scopes["klines_1h"] == "first study"


# --- symbol -------------------------------------------------------------------------------


def test_symbol_returns_newest_days_entries_and_forward_decisions(store: Store) -> None:
    answer = data.symbol(store, " aaa ", days=2)
    assert answer["symbol"] == "AAAUSDT"
    assert answer["days"] == [
        {"decision_date": "2026-12-03", "feature_date": "2026-12-02", "turnover_rank": 5,
         "close_price": 1.5, "ret_7d": 0.123457, "funding_7d": 0.0001},
        {"decision_date": "2026-12-02", "feature_date": "2026-12-01", "turnover_rank": 5,
         "close_price": 1.5, "ret_7d": 0.123457, "funding_7d": 0.0001},
    ]  # fmt: skip
    assert [e["decision_date"] for e in answer["candidate_entries"]] == ["2026-12-02", "2026-12-01"]
    assert [f["decision_date"] for f in answer["forward"]] == ["2026-12-02"]
    hedge = data.symbol(store, "BTCUSDT", days=500)
    assert len(hedge["days"]) == 3  # capped by what the mart has
    assert [f["symbol"] for f in hedge["forward"]] == ["CCCUSDT", "AAAUSDT"]  # as the hedge


def test_symbol_errors(store: Store) -> None:
    with pytest.raises(StoreError, match="ZZZUSDT was not a top-100 member"):
        data.symbol(store, "zzz")
    with pytest.raises(StoreError, match="Not a symbol"):
        data.symbol(store, "--")


# --- the store ----------------------------------------------------------------------------


def test_store_moves_to_a_newer_export_and_fails_without_one(root: Path, store: Store) -> None:
    assert data.candidates(store)["export"]["export_id"] == "20261124T091028Z"
    rows = mart_rows()
    rows["mart_candidate_status"] = rows["mart_candidate_status"][:1]
    write_mart_export(root / "data" / "marts", "20261125T000000Z", EXPORTED_AT, rows)
    newer = data.candidates(store)
    assert newer["export"]["export_id"] == "20261125T000000Z"
    assert len(newer["rules"]) == 1
    with pytest.raises(StoreError, match="No complete mart export"):
        Store(root / "elsewhere").open()


def test_a_broken_export_is_an_error_not_older_data(root: Path) -> None:
    broken = write_mart_export(
        root / "data" / "marts", "20261125T000000Z", EXPORTED_AT, mart_rows()
    )
    (broken / "mart_candidate_status.parquet").write_bytes(b"not parquet")
    with pytest.raises(StoreError, match="20261125T000000Z"):
        Store(root).open()


def test_queries_cannot_reach_files(store: Store) -> None:
    _, con = store.open()
    with pytest.raises(Exception, match="disabled|external"):
        con.execute("SELECT * FROM read_text('C:/Windows/win.ini')").fetchall()


# --- through an MCP client ----------------------------------------------------------------


def test_smoke_through_an_in_memory_client(store: Store) -> None:
    async def run() -> dict[str, Any]:
        async with Client(build_server(store)) as client:
            tools = (await client.list_tools()).tools
            today = await client.call_tool("today", {})
            sym = await client.call_tool("symbol", {"symbol": "AAA", "days": 1})
            bad = await client.call_tool("symbol", {"symbol": "zzz"})
            return {"tools": tools, "today": today, "symbol": sym, "bad": bad}

    result = anyio.run(run)
    tools = {t.name: t for t in result["tools"]}
    assert set(tools) == {
        "today", "candidates", "rule", "monitor", "dq", "symbol", "events", "btc",
    }  # fmt: skip
    assert all(t.annotations and t.annotations.read_only_hint for t in tools.values())
    params = {p for t in tools.values() for p in t.input_schema.get("properties", {})}
    # no SQL anywhere; event_type is checked against a fixed list
    assert params == {
        "date", "rule", "entries", "symbol", "days", "event_type", "last", "cadence", "horizon",
    }  # fmt: skip
    today = result["today"]
    assert not today.is_error
    assert json.loads(today.content[0].text)["date"] == "2026-12-03"
    sym = result["symbol"]
    assert not sym.is_error and len(json.loads(sym.content[0].text)["days"]) == 1
    bad = result["bad"]
    assert bad.is_error and "ZZZUSDT was not a top-100 member" in bad.content[0].text


def test_events_lists_upcoming_summary_and_newest_past_events(store: Store) -> None:
    answer = data.events(store, "fomc", last=2)
    assert [e["event_type"] for e in answer["upcoming"]] == ["CPI"]
    fomc = answer["types"]["FOMC"]
    assert set(answer["types"]) == {"FOMC"}
    assert [r["grouping"] for r in fomc["summary"]] == ["all", "yields"]
    assert [r["outcome_text"] for r in fomc["recent"]] == ["hold 1", "hold 2"]
    assert fomc["recent"][0]["btc_ret_24h"] == -0.02 and fomc["recent"][0]["eth_ret_24h"] == -0.03
    assert set(data.events(store)["types"]) == {"FOMC", "CPI", "NFP", "OPEX"}
    with pytest.raises(StoreError, match="Unknown event type 'XYZ'"):
        data.events(store, "xyz")


def test_events_without_the_tables_says_so(root: Path) -> None:
    rows = mart_rows()
    for table in (
        "fct_market_events",
        "fct_market_event_windows",
        "fct_market_event_path",
        "mart_market_event_summary",
    ):
        del rows[table]
    write_mart_export(root / "data" / "marts", export_id="20261204T120000Z", rows=rows,
                      exported_at=datetime.now(UTC))  # fmt: skip
    with pytest.raises(StoreError, match="event tables are not in export 20261204T120000Z"):
        data.events(Store(root))


def test_btc_answers_the_state_situation_and_survival(root: Path) -> None:
    write_mart_export(
        root / "data" / "marts",
        export_id="20261205T120000Z",
        rows=mart_rows() | make_btc_rows() | make_btc_risk_rows(),
        exported_at=EXPORTED_AT,
    )
    store = Store(root)
    try:
        answer = data.btc(store, " 3H ")
        assert [r["horizon_hours"] for r in answer["risk"]] == [4, 12, 24, 72, 168, 336]
        assert (answer["cadence"], answer["horizon"]) == ("3h", "24h")
        assert answer["intraday"]["close_price"] == 90_039
        assert answer["daily"]["decision_date"] == "2026-11-09"
        assert answer["always"]["n"] == 38
        assert len(answer["situation"]) == 19
        assert [r["leverage"] for r in answer["survival"]] == [2, 3, 5, 10, 20]
        with pytest.raises(StoreError, match="Unknown horizon '4h' for 1d"):
            data.btc(store, "1d", "4h")
        with pytest.raises(StoreError, match="Unknown cadence"):
            data.btc(store, "1w")
    finally:
        store.close()


def test_btc_without_the_tables_says_so(store: Store) -> None:
    with pytest.raises(StoreError, match="The BTC tables are not in export"):
        data.btc(store)
