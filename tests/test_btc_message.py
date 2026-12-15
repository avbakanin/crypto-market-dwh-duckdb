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
          "ret_3h": 0.034, "ret_24h": -0.115, "funding_last": 0.000066, "oi_chg_24h": 0.003,
          "oi_coins_chg_24h": 0.076, "premium_24h": -0.00034}]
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
    assert lines[1] == "44,394 · 3 h +3.4% · 24 h -11.5% · 7 d +1.0% · 30 d -40.0% (close D-1)"
    assert lines[2].startswith("vs SMA 200 ") and lines[2].endswith(" a year (close D-1)")
    assert lines[3] == (
        "MVRV 1.00 (day D-2, realized price 50,000) · funding +0.0066% · "
        "OI 24 h +0.3% USD / +7.6% BTC · premium -0.034%"
    )
    assert "Expected move" not in text  # no risk mart in this warehouse
    analog = lines.index(next(x for x in lines if x.startswith("Most similar days")))
    assert lines[analog + 1] == "  2020-06-01: +1.0% / +12.3%, +0.3%"  # the twin first
    assert "2025-08-01" not in text  # the holdout's twin is never compared
    assert "Crashes" not in text  # down 5 % in 14 days: no crash table
    assert lines[-2] == bm.NO_RULES
    assert lines[-1] == (
        "btc_v3 (forward test from 2026-12-06): none fires; liq_flush_long 0/30 closed, "
        "liq_squeeze_short 0/30 closed"
    )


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
    assert "Expected move (1 sigma, price range) · leverage surviving 95 / 99 %:" in text
    # Rounded down; the range is around the 3-hour close 44,394.
    assert "  4 h ±1.0% (43,950-44,838): long 9.9x / <1x, short 3.2x / 1.0x" in text
    assert "  14 d ±6.6% (41,464-47,324): long 9.9x / <1x, short 3.2x / 1.0x" in text
    assert "  incl. FOMC 11-06 19:00, CPI 11-13 13:30 (UTC) in the hold" in text
    assert text.splitlines()[-2].startswith("Rules: 1 survived the gates")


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
    assert sent[0].splitlines()[-2] == bm.NO_RULES  # in full once a day
    assert sent[1].splitlines()[-2] == bm.NO_RULES_SHORT


def test_a_missing_mvrv_says_coinmetrics_is_late(tmp_path: Path) -> None:
    con = connection()
    con.execute("update marts.mart_btc_daily set mvrv = null where decision_date = '2026-12-05'")
    _, text = bm.message(con, tmp_path, full=False)
    assert text.splitlines()[3].startswith("MVRV - (CoinMetrics of D-2 not in yet) · funding")


def test_open_interest_without_coins_shows_the_usdt_change_alone(tmp_path: Path) -> None:
    con = connection()
    con.execute("update marts.mart_btc_3h set oi_coins_chg_24h = null")
    _, text = bm.message(con, tmp_path, full=False)
    assert " · OI 24 h +0.3% · premium" in text.splitlines()[3]


def test_liquidations_are_read_before_t_from_the_collector(tmp_path: Path) -> None:
    con = connection()
    con.execute("create schema staging")
    con.execute(
        "create table staging.stg_binance__um_liquidations as select * from (values "
        "('BTCUSDT', timestamptz '2026-11-20 00:00:00+00', 'long', 100.0), "
        "('BTCUSDT', timestamptz '2026-12-05 16:30:00+00', 'long', 5000.0), "
        "('ETHUSDT', timestamptz '2026-12-05 17:58:00+00', 'short', 7.0), "
        "('BTCUSDT', timestamptz '2026-12-05 18:02:00+00', 'long', 1e9)) "
        "as t (contract_symbol, trade_time, liquidated_side, notional_usdt)"
    )
    state = bm.liquidations(con, T)
    assert state["long_3h_usd"] == 5000.0  # 18:02 is after T
    assert state["ready"] is True  # 15 days collected, data to T (ETH counts as the collector)
    assert state["long_median_3h_usd"] == 0.0
    assert bm.liquidations(connection(), T)["ready"] is False  # no table


def test_main_appends_a_chained_journal_of_each_sent_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = tmp_path / "w.duckdb"
    con = connection(risk=True)
    con.execute(f"attach '{warehouse.as_posix()}' as w; create schema w.marts")
    for table in ("mart_btc_daily", "mart_btc_3h", "mart_btc_risk"):
        con.execute(f"create table w.marts.{table} as select * from marts.{table}")
    con.close()
    from signals import notify

    monkeypatch.setattr(notify, "send", lambda text: None)
    out = tmp_path / "out"
    args = ["--warehouse", str(warehouse), "--out-dir", str(out), "--engine-dir", str(tmp_path)]
    assert bm.main(args, clock=lambda: T + timedelta(minutes=10)) == 0
    (out / "20261205T1800Z.txt").rename(out / "20261205T1500Z.txt")  # as if 15:00 was sent
    assert bm.main(args, clock=lambda: T + timedelta(minutes=10)) == 0
    lines = (out / "journal.jsonl").read_bytes().splitlines()
    first, second = (json.loads(x) for x in lines)
    assert first["prev_sha256"] is None
    import hashlib

    assert second["prev_sha256"] == hashlib.sha256(lines[0]).hexdigest()
    assert first["decision_time"] == "2026-12-05T18:00:00+00:00"
    assert first["oi_coins_chg_24h"] == 0.076
    assert first["close_price"] == 44_394.0 and first["mvrv"] == 1.0
    assert [r["horizon_hours"] for r in first["risk"]] == [4, 12, 24, 72, 168, 336]
    assert first["risk"][0]["lev_long_p95"] == 9.9
    assert first["liquidations"]["ready"] is False and first["btc_v3"] == []


def test_leverage_check_counts_the_closed_holds() -> None:
    moment = datetime(2026, 12, 7, 0, tzinfo=UTC)
    records = []
    found = {}
    for i in range(10):
        t = moment + timedelta(hours=3 * i)
        records.append(
            {"decision_time": t.isoformat(),
             "risk": [{"horizon_hours": h, "lev_long_p95": 5.0, "lev_long_p99": 2.0,
                       "lev_short_p95": 5.0, "lev_short_p99": 2.0} for h in (4, 12, 24)]}
        )  # fmt: skip
        for h in (4, 12):  # 24 hours not closed yet
            found[(t, h)] = {
                "max_leverage_long": 4.0 if i == 0 else 10.0,
                "max_leverage_short": 10.0,
            }
    text = bm.leverage_check(records, found)
    assert text == (
        "Leverage check, forward since 12-07 (20 holds closed): the 95 % line survived long 90% "
        "/ short 100%, the 99 % line 100% / 100%"
    )
    assert bm.leverage_check(records[:9], found) is None  # 18 holds: too few


def test_label_key_takes_hours_from_the_3h_cadence_and_days_from_the_daily() -> None:
    t = pd.Timestamp("2026-12-07 00:00", tz="UTC")
    df = pd.DataFrame(
        {"cadence": ["3h", "1d", "1d", "3h"], "decision_time": [t, t, t, t],
         "horizon_hours": [24, 24, 72, 4], "max_leverage_long": [1.0, 2.0, 3.0, 4.0]}
    )  # fmt: skip
    keys = bm.label_key(df)
    assert {k[1]: v["max_leverage_long"] for k, v in keys.items()} == {24: 1.0, 72: 3.0, 4: 4.0}
