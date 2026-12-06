"""The BTC message after every run (signals/btc_message.py)."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pytest

from signals import btc_message as bm
from tests.factories import make_btc_risk_rows

T = datetime(2026, 12, 5, 18, tzinfo=UTC)
DAYS = pd.date_range("2016-01-01", "2026-12-05", freq="D")
TWIN = date(2020, 6, 1)  # the past day most like today
LATE_TWIN = date(2025, 8, 1)  # as alike, but in the holdout: never compared
CRASHES = (date(2018, 2, 5), date(2018, 3, 1), date(2020, 3, 13))  # 03-01 is in 02-05's cooldown


def daily_rows(crash_now: bool) -> pd.DataFrame:
    n = len(DAYS)
    rng = np.random.default_rng(3)
    df = pd.DataFrame(
        {
            "decision_date": DAYS.date,
            "close_price": 10_000.0 + np.arange(n),
            "ret_7d": 0.01,
            "ret_14d": 0.0,
            "ret_30d": rng.normal(0.05, 0.1, n),
            "close_to_sma200": rng.normal(0.1, 0.2, n),
            "drawdown_365d": -np.abs(rng.normal(0.2, 0.1, n)),
            "rv_30d": np.abs(rng.normal(0.03, 0.01, n)) + 0.005,
            "mvrv": np.abs(rng.normal(1.8, 0.5, n)) + 0.5,
            "realized_price_usd": 50_000.0,
            "net_long_7d": 0.01,
            "net_long_14d": 0.02,
        }
    )
    today = {"ret_30d": -0.4, "close_to_sma200": -0.35, "drawdown_365d": -0.55, "rv_30d": 0.04,
             "mvrv": 1.0, "ret_14d": -0.2 if crash_now else -0.05}  # fmt: skip
    for day in (TWIN, LATE_TWIN, date(2026, 12, 5)):
        for k, v in today.items():
            df.loc[df["decision_date"] == day, k] = v
    df.loc[df["decision_date"] == TWIN, "net_long_14d"] = 0.123
    for day in CRASHES:
        df.loc[df["decision_date"] == day, "ret_14d"] = -0.3
    return df


def hourly_row() -> pd.DataFrame:
    return pd.DataFrame(
        [{"decision_time": T, "decision_date": T.date(), "close_price": 44_394.0,
          "ret_3h": 0.034, "ret_24h": -0.115, "funding_last": 0.000066, "oi_chg_24h": -0.173,
          "premium_24h": -0.00034}]
    )  # fmt: skip


def connection(crash_now: bool = False, risk: bool = False) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("create schema marts; set search_path = 'marts'; set TimeZone = 'UTC'")
    tables = {"mart_btc_daily": daily_rows(crash_now), "mart_btc_3h": hourly_row()}
    if risk:
        tables |= {k: pd.DataFrame(v) for k, v in make_btc_risk_rows().items()}
    for name, frame in tables.items():
        con.register("frame", frame)
        con.execute(f"create table marts.{name} as select * from frame")
        con.unregister("frame")
    return con


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    c = connection()
    yield c
    c.close()


def test_message_has_the_state_analogs_from_before_the_holdout_and_the_rules(
    con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    moment, text = bm.message(con, tmp_path)
    assert moment == T
    lines = text.splitlines()
    assert lines[0] == "₿ BTC 2026-12-05 18:00 UTC (19:00 UTC+1) - CONTEXT, not a signal"
    assert lines[1] == "44,394 · 3 h +3.4% · 24 h -11.5% · 7 d +1.0% · 30 d -40.0%"
    assert lines[3].startswith("MVRV 1.00 (day D-2, realized price 50,000) · funding +0.0066%")
    assert "Expected move" not in text  # no risk mart in this warehouse
    analog = lines.index(next(x for x in lines if x.startswith("Most similar days")))
    assert lines[analog + 1] == "  2020-06-01: +1.0% / +12.3%, +0.3%"  # the twin first
    assert "2025-08-01" not in text  # the holdout's twin is never compared
    assert "Crashes" not in text  # down 5 % in 14 days: no crash table
    assert lines[-1] == bm.NO_RULES


def test_crash_table_when_btc_falls_hard(tmp_path: Path) -> None:
    con = connection(crash_now=True)
    _, text = bm.message(con, tmp_path)
    assert "BTC is -20.0% in 14 d. Crashes before 2025-07 (14 d <= -25%)" in text
    assert "  2018-02-05 -30.0%: +2.0%, +0.3%" in text
    assert "2018-03-01" not in text  # inside the first crash's cooldown
    assert "  2020-03-13 -30.0%" in text


def test_risk_lines_and_survivors(tmp_path: Path) -> None:
    con = connection(risk=True)
    run = tmp_path / "20270101T000000Z"
    run.mkdir()
    (run / "survivors.json").write_text(json.dumps([{"text": "BTC 1d v2: x -> long 7d"}]))
    _, text = bm.message(con, tmp_path)
    assert "Expected move (1 sigma) · leverage surviving 95 / 99 %:" in text
    assert "  4 h ±1.0%: long 9.9x / <1x, short 3.2x / 1.0x" in text  # rounded down
    assert "  14 d ±6.6%: long 9.9x / <1x, short 3.2x / 1.0x" in text  # sigma_event
    assert "  incl. FOMC 11-06 19:00 (UTC) in the hold" in text
    assert text.splitlines()[-1].startswith("Rules: 1 survived the gates")


def test_analogs_keep_their_distance_in_time() -> None:
    past = pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2020-01-01", "2020-01-05", "2020-02-01"]),
            **{f: [0.0, 0.0, 1.0] for f in bm.ANALOG_FEATURES},
        }
    )
    near = bm.analogs(past, dict.fromkeys(bm.ANALOG_FEATURES, 0.0))
    assert near["decision_date"].dt.strftime("%m-%d").tolist() == ["01-01", "02-01"]
    assert bm.analogs(past, {**dict.fromkeys(bm.ANALOG_FEATURES, 0.0), "mvrv": None}).empty


def test_main_sends_once_per_decision_and_never_a_stale_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = tmp_path / "w.duckdb"
    con = connection()
    con.execute(f"attach '{warehouse.as_posix()}' as w; create schema w.marts")
    for table in ("mart_btc_daily", "mart_btc_3h"):
        con.execute(f"create table w.marts.{table} as select * from marts.{table}")
    con.close()
    sent: list[str] = []
    from signals import notify

    monkeypatch.setattr(notify, "send", sent.append)
    out = tmp_path / "out"
    args = ["--warehouse", str(warehouse), "--out-dir", str(out), "--engine-dir", str(tmp_path)]
    args += ["--nothing-new-exit-code", "99"]
    assert bm.main(args, clock=lambda: T + timedelta(hours=7)) == 99  # stale
    assert not sent and not out.exists()
    assert bm.main(args, clock=lambda: T + timedelta(minutes=10)) == 0
    assert len(sent) == 1
    assert (out / "20261205T1800Z.txt").read_text(encoding="utf-8") == sent[0] + "\n"
    assert bm.main(args, clock=lambda: T + timedelta(hours=1)) == 99  # sent already
    assert len(sent) == 1


def test_later_messages_of_the_day_leave_out_the_similar_days_and_crashes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = tmp_path / "w.duckdb"
    con = connection(crash_now=True)
    con.execute(f"attach '{warehouse.as_posix()}' as w; create schema w.marts")
    for table in ("mart_btc_daily", "mart_btc_3h"):
        con.execute(f"create table w.marts.{table} as select * from marts.{table}")
    con.close()
    sent: list[str] = []
    from signals import notify

    monkeypatch.setattr(notify, "send", sent.append)
    out = tmp_path / "out"
    out.mkdir()
    (out / "20261204T2100Z.txt").write_text("yesterday's last")
    args = ["--warehouse", str(warehouse), "--out-dir", str(out), "--engine-dir", str(tmp_path)]
    assert bm.main(args, clock=lambda: T + timedelta(minutes=10)) == 0
    assert "Most similar days" in sent[0] and "Crashes" in sent[0]  # the day's first
    (out / "20261205T1800Z.txt").rename(out / "20261205T1500Z.txt")  # as if 15:00 was sent
    assert bm.main(args, clock=lambda: T + timedelta(minutes=10)) == 0
    assert "Most similar days" not in sent[1] and "Crashes" not in sent[1]
    assert sent[1].splitlines()[:4] == sent[0].splitlines()[:4]  # the state stays
    assert sent[1].splitlines()[-1] == bm.NO_RULES
