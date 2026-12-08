"""Tests for signals/events.py: which events make the block, what it says, positions."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from signals import events as ev

NOW = datetime(2026, 12, 9, 0, 10, tzinfo=UTC)


def event(event_id: str, kind: str, moment: str, **outcome: Any) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "event_type": kind,
        "event_time_utc": pd.Timestamp(moment, tz="UTC"),
        "detail": outcome.pop("detail", None),
        "ref_month": outcome.pop("ref_month", None),
        "outcome_text": None,
        "dgs2_change_bp": None,
        **outcome,
    }


def summary(kind: str, grouping: str, group: str, symbol: str, n: int, **values: Any) -> dict:
    row = {
        "event_type": kind,
        "grouping": grouping,
        "group_value": group,
        "symbol": symbol,
        "n_events": n,
        "abs_ret_4h": 0.013,
        "base_abs_ret_4h": 0.005,
        "ratio_abs_ret_4h": 2.6,
        "ratio_abs_ret_24h": 1.5,
        "up_share_24h": 0.25,
        "ret_24h": -0.034,
        "ret_24h_low": -0.053 if n >= 10 else None,
        "ret_24h_high": 0.009 if n >= 10 else None,
    }
    for side in ("long", "short"):
        row[f"survive_{side}_10x"] = 0.9
        row[f"base_survive_{side}_10x"] = 0.97
    return row | values


def calendar() -> ev.Calendar:
    events = pd.DataFrame(
        [
            event("FOMC-2026-10-28", "FOMC", "2026-10-28 18:00", outcome_text="hold 4.00%",
                  dgs2_change_bp=-3),
            event("NFP-2026-12-04", "NFP", "2026-12-04 13:30", outcome_text="payrolls -6k"),
            event("FOMC-2026-12-09", "FOMC", "2026-12-09 19:00", detail="scheduled"),
            event("CPI-2026-12-10", "CPI", "2026-12-10 13:30"),
            event("OPEX-2026-12-25", "OPEX", "2026-12-25 08:00", detail="quarterly"),
            event("FOMC-2027-01-27", "FOMC", "2027-01-27 19:00", detail="scheduled"),
        ]
    )  # fmt: skip
    rows = [
        summary("FOMC", "all", "all", "BTCUSDT", 56),
        summary("FOMC", "yields", "yields_up", "BTCUSDT", 13),
        summary("FOMC", "yields", "yields_down", "BTCUSDT", 9),  # too few for a line
        summary("FOMC", "yields", "flat", "BTCUSDT", 25),  # not a surprise: no line
        summary("FOMC", "all", "all", "ETHUSDT", 56, ratio_abs_ret_4h=2.3),
        summary("CPI", "all", "all", "BTCUSDT", 82),
    ]
    windows = pd.DataFrame([{"event_id": "FOMC-2026-10-28", "symbol": "BTCUSDT", "ret_24h": 0.012}])
    return ev.Calendar(events, pd.DataFrame(rows), windows)


def test_no_event_today_or_tomorrow_no_block() -> None:
    assert ev.section(NOW + timedelta(days=4), calendar(), []) is None


def test_block_lists_today_and_tomorrow_with_their_history() -> None:
    text = ev.section(NOW, calendar(), [])
    assert text is not None
    lines = text.splitlines()
    assert lines[0].startswith("📅 EVENTS - context, not a signal")
    assert lines[1] == "Today 19:00 UTC (20:00 UTC+1): FOMC rate decision"
    assert "BTC 2026-2026, n=56: move 4h ×2.6 of usual (median |4h| 1.3% vs 0.5%)" in text
    assert "24h: up 25%, median -3.4% [-5.3%; +0.9%]" in text
    assert "10x survived 24h: long 90% / short 90% (usual 97% / 97%)" in text
    assert "2y yield up (n=13): 24h median -3.4% [-5.3%; +0.9%]" in text
    assert "2y yield down" not in text and "flat" not in text
    assert "ETH: move 4h ×2.3" in text
    assert "Last: 2026-10-28 hold 4.00%, 2y -3bp, BTC 24h +1.2%" in text
    assert "Tomorrow 13:30 UTC (14:30 UTC+1): US CPI" in text
    assert "Expiry" not in text  # the 25th is not tomorrow
    assert lines[-1] == "Next: FOMC rate decision 2027-01-27 19:00 UTC"  # expiries skipped


def test_a_type_without_complete_history_says_so() -> None:
    cal = calendar()
    text = ev.section(datetime(2026, 12, 24, 0, 10, tzinfo=UTC), cal, [])
    assert text is not None
    assert "Tomorrow 08:00 UTC (09:00 UTC+1): Deribit option expiry (quarterly)" in text
    assert "no past event with complete prices yet" in text


def test_positions_held_through_the_event_are_counted() -> None:
    entry = datetime(2026, 12, 2, 1, tzinfo=UTC)
    held = [
        ev.Position("forward test", "AAAUSDT", "long, hedged", entry, entry + timedelta(14)),
        ev.Position("forward test", "BBBUSDT", "short", entry, entry + timedelta(14)),
        ev.Position("candidate", "CCCUSDT", "long", entry, entry + timedelta(8)),  # to 12-10 01:00
    ]
    text = ev.section(NOW, calendar(), held)
    assert text is not None
    fomc, cpi = text.split("Tomorrow")
    assert "held through it: forward test 2 (1 long, 1 short); candidate 1 (1 long" in fomc
    assert "held through it: forward test 2 (1 long, 1 short)\n" in cpi + "\n"
    assert "candidate" not in cpi


def test_positions_read_from_the_log_and_the_candidates(tmp_path: Path) -> None:
    with duckdb.connect(str(tmp_path / "w.duckdb")) as con:
        con.execute("set TimeZone = 'UTC'")
        con.execute("create schema marts")
        con.execute(
            """create table marts.fct_signal_log as select * from (values
            (date '2026-12-01', 'AAAUSDT', 'long', 0.4, 'trade', 'open',
             timestamptz '2026-12-15 01:00:00+00'),
            (date '2026-11-01', 'OLDUSDT', 'long', 0.0, 'trade', 'closed',
             timestamptz '2026-11-15 01:00:00+00'),
            (date '2026-12-02', null, null, null, 'no_trade', 'open', null))
            as t (decision_date, symbol, side, hedge_ratio, status, outcome_status,
                  planned_exit_time)"""
        )
        status = {
            "entries": [
                {"decision_date": "2026-12-05", "symbol": "CCCUSDT", "side": "long",
                 "horizon_days": 7, "closed": False},
                {"decision_date": "2026-11-20", "symbol": "DDDUSDT", "side": "long",
                 "horizon_days": 7, "closed": True},
            ]
        }  # fmt: skip
        held = ev.positions(con, status)
        # The day logged after the build: its trades come from the journal; a day the mart
        # has is not counted twice.
        journal_rows = [
            {"decision_date": date(2026, 12, 2), "status": "trade", "symbol": "AAAUSDT",
             "side": "long", "hedge_ratio": 0.4, "exit_time": "2026-12-16T01:00:00+00:00"},
            {"decision_date": date(2026, 12, 3), "status": "trade", "symbol": "EEEUSDT",
             "side": "short", "hedge_ratio": 0.0, "exit_time": "2026-12-17T01:00:00+00:00"},
            {"decision_date": date(2026, 12, 3), "status": "no_trade", "reason": "max_open"},
        ]  # fmt: skip
        added = ev.positions(con, status, journal_rows)
    assert added == [
        *held[:1],
        ev.Position(
            "forward test",
            "EEEUSDT",
            "short",
            datetime(2026, 12, 3, 1, tzinfo=UTC),
            datetime(2026, 12, 17, 1, tzinfo=UTC),
        ),
        *held[1:],
    ]
    assert held == [
        ev.Position(
            "forward test",
            "AAAUSDT",
            "long, hedged",
            datetime(2026, 12, 1, 1, tzinfo=UTC),
            datetime(2026, 12, 15, 1, tzinfo=UTC),
        ),
        ev.Position(
            "candidate",
            "CCCUSDT",
            "long",
            datetime(2026, 12, 5, 1, tzinfo=UTC),
            datetime(2026, 12, 12, 1, tzinfo=UTC),
        ),
    ]
