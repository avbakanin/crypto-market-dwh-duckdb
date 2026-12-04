"""Grammar v4: shorts of pumps (rare extremes, a three-state sequence), the extreme grid of
levels and how gates 1-5 treat a rare event."""

from __future__ import annotations

from collections import Counter
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from research import engine, grammar
from research.grammar import Condition, Rule
from tests.test_engine import FAST, HORIZONS, synthetic_panel

Q99 = 2.3263478740408408  # of the standard normal


def test_v4_adds_only_new_rules_and_older_ones_keep_their_hashes() -> None:
    v1, v2, v3, v4 = grammar.rules(), grammar.rules_v2(), grammar.rules_v3(), grammar.rules_v4()
    assert grammar.grammar_rules() == v1 + v2 + v3 + v4
    assert v1[0].hash == "8391b4eb144c647b"
    assert v1[0].text == "ret_1d < q10 -> long 1d"
    assert len(v4) == (2 + 2 * 2 * 2) * 2 * 4 == 80
    assert len({r.hash for r in v1 + v2 + v3 + v4}) == 31_488 + 80


def test_v4_is_short_only_without_the_core_filter() -> None:
    v4 = grammar.rules_v4()
    assert Counter(r.side for r in v4) == {"short": 40, "short_hedged": 40}
    assert not any(c.is_filter for r in v4 for c in r.conditions)
    extremes = [r.conditions for r in v4 if len(r.conditions) == 1]
    assert {c for (c,) in extremes} == {Condition("ret_7d", 0.99), Condition("ret_7d", 0.995)}
    sequences = {r.conditions for r in v4 if len(r.conditions) == 3}
    assert len(sequences) == 8
    for pump, reversal, heat in sequences:
        assert (pump.feature, reversal.feature, heat.feature) == ("ret_7d", "ret_1d", "funding_1d")
        assert not pump.below and reversal.below and not heat.below


def test_extreme_levels_move_on_their_own_grid() -> None:
    def moved(q: float) -> list[float]:
        return [n[0].q for n in grammar.neighbours((Condition("ret_7d", q),))]

    assert moved(0.99) == [0.98, 0.995]
    assert moved(0.995) == [0.99, 0.999]
    sequence = (Condition("ret_7d", 0.95), Condition("ret_1d", 0.10), Condition("funding_1d", 0.8))
    assert [tuple(c.q for c in n) for n in grammar.neighbours(sequence)] == [
        (0.90, 0.10, 0.8),
        (0.95, 0.05, 0.8),
        (0.95, 0.20, 0.8),
        (0.95, 0.10, 0.7),
        (0.95, 0.10, 0.9),
    ]


def test_level_text_keeps_old_names_and_shows_fractional_ones() -> None:
    assert Condition("a", 0.05).text == "a < q05"
    assert Condition("a", 0.3).text == "a < q30"
    assert Condition("a", 0.995).text == "a > q99.5"
    assert Condition("a", 0.999).text == "a > q99.9"


def test_extreme_thresholds_are_point_in_time() -> None:
    panel = synthetic_panel(3, symbols=10)
    th = grammar.thresholds(panel, ("fa",))
    assert all((("fa", q) in th.values) for q in grammar.EXTREME_GRID)
    later = panel.copy()
    cut = pd.Timestamp("2023-01-01")
    later.loc[later["decision_date"] >= cut, "fa"] = 99.0
    th_later = grammar.thresholds(later, ("fa",))
    months = th.months <= grammar.month_number(pd.Series([cut]))[0]  # up to January 2023
    for q in grammar.EXTREME_GRID:
        np.testing.assert_array_equal(
            th.values[("fa", q)][months], th_later.values[("fa", q)][months]
        )
    defined = ~np.isnan(th.values[("fa", 0.99)])
    assert defined.any()
    assert (th.values[("fa", 0.99)][defined] <= th.values[("fa", 0.995)][defined]).all()


def pump_panel(plant: float, one_symbol: bool = False) -> pd.DataFrame:
    """The synthetic panel with a short planted where fa > its q99: the gross return falls
    by `plant` (only for S00USDT with `one_symbol`)."""
    panel = synthetic_panel(1)
    hit = panel["fa"].to_numpy() > Q99
    if one_symbol:
        hit &= panel["symbol"].to_numpy() == "S00USDT"
    for h in HORIZONS:
        panel.loc[hit, f"nl_{h}"] -= plant
        panel.loc[hit, f"ns_{h}"] += plant
        panel[f"mael_{h}"] = np.minimum(panel[f"nl_{h}"], 0) - 0.02
        panel[f"maes_{h}"] = np.minimum(panel[f"ns_{h}"], 0) - 0.02
    return panel


EXTREME = Rule((Condition("fa", 0.99),), "short", 7)


def extreme_rules() -> list[Rule]:
    return [
        Rule((Condition("fa", q),), s, h)
        for q in (0.99, 0.995)
        for s in ("short", "long")
        for h in HORIZONS
    ]


def test_a_planted_rare_short_passes_every_gate() -> None:
    outcome = engine.run(pump_panel(0.05), extreme_rules(), {}, FAST)
    table = outcome.table.set_index("hash")
    assert table.loc[EXTREME.hash, "passed"] == 2
    assert table.loc[EXTREME.hash, ["gate3", "gate4"]].all()
    kept = [s["definition"] for s in outcome.survivors]
    assert kept and all(d["side"] == "short" for d in kept)
    assert any(d["conditions"] == [["fa", 0.99]] for d in kept)


def test_a_rare_short_whose_profit_is_one_coin_fails_concentration() -> None:
    no_year_check = replace(FAST, min_year_events=10**6)  # the other coins' years lose
    disc, val, _ = engine.frames(pump_panel(0.5, one_symbol=True), [EXTREME], no_year_check)
    (record,) = engine.evaluate(disc, val, [EXTREME], no_year_check)
    assert record["passed"] == 1 and record["reason"] == "concentration"


@pytest.mark.parametrize("q", [0.99, 0.995])
def test_the_extreme_rules_of_the_grammar_have_thresholds_for_their_neighbours(q: float) -> None:
    rule = Rule((Condition("ret_7d", q),), "short", 7)
    panel = synthetic_panel(4, symbols=10).rename(columns={"fa": "ret_7d"})
    disc, _, _ = engine.frames(panel, [rule], FAST)
    for moved in grammar.neighbours(rule.conditions):
        assert disc.mask(moved).sum() > 0
