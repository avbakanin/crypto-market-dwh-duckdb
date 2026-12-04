"""Grammar v3: the alts-vs-BTC regime, symmetric, and its regime-days check in gate 1."""

from __future__ import annotations

from collections import Counter

import numpy as np
import pandas as pd
import pytest

from research import engine, grammar
from research.grammar import CORE_FILTER, Condition, Rule
from tests.test_engine import FAST, synthetic_panel

REGIME = "alts_beat_btc_60d"


def test_v3_adds_only_new_rules_and_older_ones_keep_their_hashes() -> None:
    v1, v2, v3 = grammar.rules(), grammar.rules_v2(), grammar.rules_v3()
    assert grammar.grammar_rules()[: len(v1) + len(v2) + len(v3)] == v1 + v2 + v3
    assert v1[0].hash == "8391b4eb144c647b"
    assert len(v3) == (4 + 33 * 4) * 4 * 4 == 2_176
    assert len({r.hash for r in v1 + v2 + v3}) == 15_872 + 13_440 + 2_176


def test_v3_is_symmetric_in_the_core_and_every_rule_has_the_regime_leg() -> None:
    v3 = grammar.rules_v3()
    assert all(r.conditions[-1] == CORE_FILTER for r in v3)
    assert all(grammar.regime_legs(r.conditions) == r.conditions[:1] for r in v3)
    assert len(set(Counter(r.side for r in v3).values())) == 1  # every side equally
    tails = Counter(r.conditions[0].below for r in v3)
    assert tails[True] == tails[False]
    assert grammar.regime_legs(grammar.rules_v2()[0].conditions) == ()


def test_alts_beat_btc_counts_core_alts_against_btc(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(grammar, "BREADTH_MIN_MEMBERS", 3)
    day1, day2, day3 = pd.to_datetime(["2026-01-01", "2026-01-02", "2026-01-03"])
    panel = pd.DataFrame(
        {
            "decision_date": [day1] * 6 + [day2] * 3 + [day3] * 4,
            "symbol": ["BTCUSDT", "A", "B", "C", "D", "E"]
            + ["BTCUSDT", "A", "B"]
            + ["A", "B", "C", "D"],
            # day 1: E is outside the core, D has no return; A and C beat BTC of 0.10
            "ret_60d": [0.10, 0.20, 0.05, 0.30, np.nan, 0.90]
            + [0.0, 0.1, 0.2]
            + [0.1, 0.2, 0.3, 0.4],
            "core": [1.0, 1.0, 1.0, 1.0, 1.0, 0.0] + [1.0] * 3 + [1.0] * 4,
        }
    )
    share = engine.alts_beat_btc(panel)
    assert share.iloc[:6].tolist() == pytest.approx([2 / 3] * 6)
    assert share.iloc[6:9].isna().all()  # two alts with a return, fewer than the minimum
    assert share.iloc[9:].isna().all()  # no BTC
    future = panel.copy()
    future.loc[future["decision_date"] > day1, "ret_60d"] = 9.0
    assert engine.alts_beat_btc(future).iloc[:6].tolist() == share.iloc[:6].tolist()


def regime_panel(validation_days: int | None) -> pd.DataFrame:
    """The planted panel (fa > q90 earns) with a market regime; with `validation_days`, the
    regime is below its q20 on only that many validation days."""
    panel = synthetic_panel(1, plant=0.05)
    panel["core"] = 1.0
    dates = panel["decision_date"]
    days = pd.Series(dates.unique())
    values = pd.Series(np.random.default_rng(2).uniform(size=len(days)), index=days)
    if validation_days is not None:
        val = days[days >= pd.Timestamp(FAST.validation_start)]
        values[val] = 5.0
        values[val.iloc[: 2 * validation_days : 2]] = -1.0
    panel[REGIME] = values.reindex(dates).to_numpy()
    return panel


RULE = Rule((Condition(REGIME, 0.2), Condition("fa", 0.8), CORE_FILTER), "long", 7)


@pytest.mark.parametrize(("validation_days", "passes"), [(None, True), (30, False)])
def test_a_regime_rule_needs_its_regime_on_60_days_of_each_period(
    validation_days: int | None, passes: bool
) -> None:
    disc, val, _ = engine.frames(regime_panel(validation_days), [RULE], FAST)
    (record,) = engine.evaluate(disc, val, [RULE], FAST)
    assert record["regime_days_disc"] >= FAST.min_regime_days
    if passes:
        assert record["regime_days_val"] >= FAST.min_regime_days
        assert record["passed"] >= 1 and record["reason"] != "regime_days"
    else:
        assert record["regime_days_val"] == validation_days
        assert record["passed"] == 0 and record["reason"] == "regime_days"
    assert record["regime_days_disc"] == engine.regime_days(disc, RULE.conditions[:1])


def test_rules_without_the_regime_record_no_regime_days() -> None:
    rule = Rule((Condition("fa", 0.9),), "long", 7)
    disc, val, _ = engine.frames(regime_panel(30), [rule], FAST)
    (record,) = engine.evaluate(disc, val, [rule], FAST)
    assert "regime_days_disc" not in record and record["passed"] >= 1
