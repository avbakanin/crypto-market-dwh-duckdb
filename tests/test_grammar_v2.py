"""Grammar v2: factors, regime, hedged sides, the core filter; v1 rules keep their hashes."""

from __future__ import annotations

from collections import Counter
from datetime import date
from typing import cast

import numpy as np
import pandas as pd
import pytest

from research import engine, grammar
from research.grammar import CORE_FILTER, Condition, Rule
from signals import candidates
from tests.test_engine import FAST, synthetic_panel


def test_v1_rules_keep_their_hashes_and_v2_adds_only_new_ones() -> None:
    v1, v2 = grammar.rules(), grammar.rules_v2()
    assert grammar.grammar_rules()[: len(v1) + len(v2)] == v1 + v2
    assert v1[0].hash == "8391b4eb144c647b"  # ret_1d < q10 -> long 1d, in results.jsonl
    assert len({r.hash for r in v1 + v2}) == len(v1) + len(v2) == 15_872 + 13_440


def test_every_v2_rule_is_in_the_core_universe_and_hedged_only_with_a_factor_or_alone() -> None:
    v2 = grammar.rules_v2()
    assert all(r.conditions[-1] == CORE_FILTER for r in v2)
    assert all(not c.is_filter for r in v2 for c in r.conditions[:-1])
    for rule in v2:
        legs = [c.feature for c in rule.conditions[:-1]]
        if rule.hedged and len(legs) == 2:
            assert legs[0] in grammar.FACTORS
    counts = Counter(r.side for r in v2)
    assert counts["long_hedged"] == counts["short_hedged"] == (15 * 4 + 7 * 13 * 4) * 4
    assert counts["long"] == counts["short"] == counts["long_hedged"] + 8 * 26 * 4 * 4


def test_the_filter_has_no_threshold_no_neighbours_and_meets_where_positive() -> None:
    conditions = (Condition("fa", 0.2), CORE_FILTER)
    assert all(n[-1] == CORE_FILTER for n in grammar.neighbours(conditions))
    assert len(grammar.neighbours(conditions)) == 2
    panel = synthetic_panel(0, symbols=10)
    panel[grammar.CORE] = (panel["symbol"] < "S05USDT").astype(float)
    th = grammar.thresholds(panel, ("fa", grammar.CORE))
    assert ("core", 1.0) not in th.values
    index = th.month_index(cast(pd.Series, panel["decision_date"]))
    hit = grammar.mask(th, index, lambda f: panel[f].to_numpy(dtype=float), conditions)
    alone = grammar.mask(th, index, lambda f: panel[f].to_numpy(dtype=float), conditions[:1])
    assert hit.any() and np.array_equal(hit, alone & (panel["core"].to_numpy() > 0))
    text = Rule(conditions, "short_hedged", 7).text
    assert text == "fa < q20 and core universe -> short_hedged 7d"


def labels_frame() -> pd.DataFrame:
    """Two days: BTCUSDT and two coins; the coin C has no beta."""
    return pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2026-01-01"] * 4 + ["2026-01-02"]),
            "symbol": ["BTCUSDT", "AUSDT", "BUSDT", "CUSDT", "AUSDT"],
            "beta_btc_30d": [1.0, 1.5, 4.0, np.nan, -0.5],
            "nl_7": [0.02, 0.05, 0.01, 0.03, 0.04],
            "ns_7": [-0.03, -0.06, -0.02, -0.04, -0.05],
            "mael_7": [-0.01, -0.10, -0.05, -0.02, -0.03],
            "maes_7": [-0.04, -0.08, -0.03, -0.05, -0.06],
            "mfel_7": [0.03, 0.12, 0.04, 0.05, 0.06],
            "mfes_7": [0.01, 0.02, 0.03, 0.01, 0.02],
            "cost_7": [0.001, 0.002, 0.003, 0.002, 0.002],
        }
    )


def test_hedged_labels_add_the_opposite_btc_leg_of_the_clipped_beta() -> None:
    out = engine.add_hedged_labels(labels_frame(), [7]).set_index(["decision_date", "symbol"])
    a = out.loc[(pd.Timestamp("2026-01-01"), "AUSDT")]
    assert a["nlh_7"] == pytest.approx(0.05 + 1.5 * -0.03)  # long coin + short BTC
    assert a["nsh_7"] == pytest.approx(-0.06 + 1.5 * 0.02)
    assert a["maelh_7"] == pytest.approx(-0.10 + 1.5 * -0.04)
    assert a["maesh_7"] == pytest.approx(-0.08 + 1.5 * -0.01)
    assert a["mfelh_7"] == pytest.approx(max(0.12 + 1.5 * -0.04, a["nlh_7"]))
    assert a["costh_7"] == pytest.approx(0.002 + 1.5 * 0.001)
    b = out.loc[(pd.Timestamp("2026-01-01"), "BUSDT")]
    assert b["nlh_7"] == pytest.approx(0.01 + 3.0 * -0.03)  # beta 4 clipped to 3
    for key in [("2026-01-01", "BTCUSDT"), ("2026-01-01", "CUSDT"), ("2026-01-02", "AUSDT")]:
        row = out.loc[(pd.Timestamp(key[0]), key[1])]
        if key[1] == "AUSDT":  # no BTCUSDT row that day: no hedge
            assert np.isnan(row["nlh_7"])
        else:
            assert np.isnan(row[["nlh_7", "nsh_7", "maelh_7", "costh_7"]].astype(float)).all()


def test_negative_beta_hedges_nothing() -> None:
    frame = labels_frame()
    frame.loc[1, "beta_btc_30d"] = -0.5
    a = engine.add_hedged_labels(frame, [7]).iloc[1]
    assert a["nlh_7"] == pytest.approx(0.05) and a["costh_7"] == pytest.approx(0.002)


def test_the_frame_reads_each_sides_labels_and_costs() -> None:
    panel = synthetic_panel(3, symbols=8)
    panel["symbol"] = panel["symbol"].replace({"S00USDT": "BTCUSDT"})
    panel["beta_btc_30d"] = 1.0
    panel = engine.add_hedged_labels(panel, (1, 7))
    rule = Rule((Condition("fa", 0.9),), "short_hedged", 7)
    _, val, _ = engine.frames(panel, [rule], FAST)
    np.testing.assert_array_equal(val.net[("short_hedged", 7)], val.panel["nsh_7"])
    np.testing.assert_array_equal(val.cost[("short_hedged", 7)], val.panel["costh_7"])
    np.testing.assert_array_equal(val.cost[("short", 7)], val.panel["cost_7"])
    assert np.isnan(val.net[("short_hedged", 7)][val.panel["symbol"] == "BTCUSDT"]).all()


def test_gate_2_doubles_the_hedged_costs() -> None:
    panel = synthetic_panel(1, plant=0.01)  # the planted rule of tests/test_engine.py
    panel["symbol"] = panel["symbol"].replace({"S00USDT": "BTCUSDT"})
    panel["beta_btc_30d"] = 0.0  # the pair is the coin alone
    panel = engine.add_hedged_labels(panel, (1, 7))
    rule = Rule((Condition("fa", 0.9),), "long_hedged", 7)
    disc, _, _ = engine.frames(panel, [rule], FAST)
    assert engine.gate2(disc, rule, FAST) is None
    panel["costh_7"] = 0.05  # the pair's costs, not the coin's, decide the check
    disc, _, _ = engine.frames(panel, [rule], FAST)
    assert engine.gate2(disc, rule, FAST) == "costs"


def test_grammar_features_rank_the_premium_and_mark_the_core() -> None:
    panel = pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2026-01-01"] * 3 + ["2026-01-02"]),
            "symbol": ["AUSDT", "BUSDT", "CUSDT", "AUSDT"],
            "ret_60d": [0.1, 0.2, 0.3, 0.4],
            "premium_7d": [0.3, 0.1, np.nan, 0.5],
            "turnover_rank": [1, 50, 51, 2],
            "history_days": [400, 180, 900, 179],
        }
    )
    out = engine.grammar_features(panel)
    assert out["rank_premium_7d"].tolist()[:2] == [0.5, 0.0]
    assert np.isnan(out["rank_premium_7d"].iloc[2])
    assert out["core"].tolist() == [1.0, 1.0, 0.0, 0.0]


def test_todays_entries_of_a_hedged_rule_carry_the_hedge_and_skip_btc() -> None:
    day = date(2026, 11, 30)
    dates = pd.date_range("2026-07-01", day, freq="D")
    symbols = ["BTCUSDT", "AUSDT", "BUSDT", "CUSDT"]
    frame = pd.DataFrame(
        {
            "decision_date": np.repeat(dates, 4),
            "symbol": np.tile(symbols, len(dates)),
            "turnover_rank": np.tile([1, 2, 3, 4], len(dates)),
            "beta_btc_30d": np.tile([1.0, 1.25, np.nan, 5.0], len(dates)),
            "core": 1.0,
        }
    )
    plain = Rule((CORE_FILTER,), "short", 7)
    hedged = Rule((CORE_FILTER,), "short_hedged", 7)
    found_plain, found_hedged = candidates.todays_entries(frame, [plain, hedged], day)
    assert [e["symbol"] for e in found_plain] == symbols
    assert found_hedged == [
        {"symbol": "AUSDT", "turnover_rank": 2, "hedge_ratio": 1.25},
        {"symbol": "CUSDT", "turnover_rank": 4, "hedge_ratio": 3.0},
    ]
    assert "hedge BTCUSDT x1.25" in candidates.entry_line(found_hedged[0], {})
    assert candidates.side_text("short_hedged") == "SHORT + LONG BTCUSDT (beta)"


def test_outcomes_of_hedged_entries_read_the_hedged_labels() -> None:
    entries = pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2026-11-30"] * 2),
            "hash": "h", "symbol": ["A", "A"], "side": ["short", "short_hedged"],
            "horizon": [7, 7], "p_edge": 0.9, "p_hit": 0.6, "turnover_rank": 1,
        }
    )  # fmt: skip
    labels = pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2026-11-30"]), "symbol": ["A"],
            "ns_7": [0.05], "nsh_7": [0.02], "maes_7": [-0.1], "maesh_7": [-0.12],
            "mfes_7": [0.2], "mfesh_7": [0.15],
        }
    )  # fmt: skip
    out = candidates.outcomes(entries, labels)
    assert out["net"].tolist() == [0.05, 0.02]
    assert out["mae"].tolist() == [-0.1, -0.12]
