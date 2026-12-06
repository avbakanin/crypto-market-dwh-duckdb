"""Grammar btc_v3 (research/btc_v3.py): liquidation features at T, fires, counted fires
and the one-time decision on forward outcomes."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pandas as pd
import pytest

from research import btc_v3

T = datetime(2026, 12, 20, 12, tzinfo=UTC)
START = datetime(2026, 11, 28, 13, tzinfo=UTC)


def events(last_long: float, base: float = 1_000.0, start: datetime = START) -> pd.DataFrame:
    """One long and one short liquidation of `base` USD per hour before T - 3 h, then
    `last_long` USD of longs (and `base` of shorts) inside the 3 hours before T."""
    rows = []
    moment = max(start, T - btc_v3.BASELINE)
    while moment < T - btc_v3.WINDOW:
        rows += [(moment, "long", base), (moment, "short", base)]
        moment += timedelta(hours=1)
    rows += [(T - timedelta(hours=2), "long", last_long), (T - timedelta(hours=1), "short", base)]
    rows.append((T + timedelta(minutes=5), "long", 1e12))  # after T: never read
    return pd.DataFrame(rows, columns=["trade_time", "liquidated_side", "notional_usdt"])


def test_the_window_before_t_against_the_median_of_30_days() -> None:
    state = btc_v3.liquidation_state(events(30_000.0), T, START, T - timedelta(minutes=8))
    assert state["ready"] is True
    assert state["long_3h_usd"] == 30_000.0
    assert state["long_median_3h_usd"] == 3_000.0  # three hourly 1 000s per window
    assert state["short_3h_usd"] == 1_000.0
    assert btc_v3.fires(state) == ["liq_flush_long"]  # 30 000 >= 10 x 3 000
    state = btc_v3.liquidation_state(events(29_999.0), T, START, T - timedelta(minutes=8))
    assert btc_v3.fires(state) == []


@pytest.mark.parametrize(
    ("collected_from", "data_to"),
    [
        (T - timedelta(days=13, hours=23), T - timedelta(minutes=8)),  # < 14 days collected
        (START, T - timedelta(minutes=31)),  # the collector lags
        (None, None),  # no table
    ],
)
def test_nothing_fires_before_the_feature_exists(collected_from, data_to) -> None:
    state = btc_v3.liquidation_state(events(1e9), T, collected_from, data_to)
    assert state["ready"] is False and btc_v3.fires(state) == []
    assert state["long_3h_usd"] == 1e9  # still logged


def test_empty_windows_count_as_zero() -> None:
    sparse = pd.DataFrame(
        [(T - timedelta(hours=1), "short", 5_000.0)],
        columns=["trade_time", "liquidated_side", "notional_usdt"],
    )
    state = btc_v3.liquidation_state(sparse, T, START, T)
    assert state["short_median_3h_usd"] == 0.0
    assert btc_v3.fires(state) == []  # a zero median never fires


def record(moment: datetime, fired: list[str]) -> dict:
    return {"decision_time": moment.isoformat(), "btc_v3": fired}


def test_counted_fires_start_at_registration_and_skip_overlaps() -> None:
    r0 = btc_v3.REGISTERED_AT
    records = [
        record(r0 - timedelta(hours=3), ["liq_flush_long"]),  # before registration
        record(r0, ["liq_flush_long"]),
        record(r0 + timedelta(hours=21), ["liq_flush_long"]),  # inside the first's 24 h
        record(r0 + timedelta(hours=24), ["liq_flush_long", "liq_squeeze_short"]),
    ]
    assert btc_v3.counted(records, "liq_flush_long") == [r0, r0 + timedelta(hours=24)]
    assert btc_v3.counted(records, "liq_squeeze_short") == [r0 + timedelta(hours=24)]


def fired_days(n: int) -> list[dict]:
    return [record(btc_v3.REGISTERED_AT + timedelta(days=i), ["liq_flush_long"]) for i in range(n)]


def test_the_decision_is_taken_once_on_the_first_30_closed() -> None:
    records = fired_days(40)
    times = btc_v3.counted(records, "liq_flush_long")
    good = {(t, "long"): 0.02 + (0.001 if i % 2 else -0.001) for i, t in enumerate(times[:30])}
    bad_later = {(t, "long"): -0.5 for t in times[30:]}  # after the decision: never moves it
    verdict = btc_v3.evaluate(records, good | bad_later, date(2027, 1, 30))[0]
    assert verdict.status == "passed" and verdict.closed == 40 and verdict.fired == 40
    assert verdict.mean == pytest.approx(0.02)
    noisy = {(t, "long"): (0.05 if i % 2 else -0.04) for i, t in enumerate(times[:30])}
    assert btc_v3.evaluate(records, noisy, date(2027, 1, 30))[0].status == "failed"


def test_collecting_until_30_then_no_power_after_the_deadline() -> None:
    records = fired_days(10)
    outcomes = {(t, "long"): 0.05 for t in btc_v3.counted(records, "liq_flush_long")}
    assert btc_v3.evaluate(records, outcomes, date(2027, 6, 1))[0].status == "collecting"
    late = btc_v3.DEADLINE + timedelta(days=1)
    assert btc_v3.evaluate(records, outcomes, late)[0].status == "no power"


def test_summary_hides_the_running_mean_while_collecting() -> None:
    records = fired_days(5)
    outcomes = {(t, "long"): 0.05 for t in btc_v3.counted(records, "liq_flush_long")}
    text = btc_v3.summary(btc_v3.evaluate(records, outcomes, date(2027, 1, 1)), [])
    assert text == (
        "btc_v3 (forward test from 2026-12-06): none fires; liq_flush_long 5/30 closed, "
        "liq_squeeze_short 0/30 closed"
    )
    fired = btc_v3.summary(btc_v3.evaluate([], {}, date(2027, 1, 1)), ["liq_squeeze_short"])
    assert fired.startswith("btc_v3 FIRES (forward test, not a signal): short liquidations")
