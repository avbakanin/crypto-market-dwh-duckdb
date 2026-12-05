"""BTC track grammar btc_v2 candidates and their power before the run (research/btc_power.py)."""

from __future__ import annotations

from dataclasses import replace

import duckdb
import numpy as np
import pandas as pd
import pytest

from research import btc_engine as be
from research import btc_grammar_v2 as g2
from research import btc_power as bp
from research import grammar
from research.btc_grammar import BtcRule
from research.grammar import Condition
from tests.test_btc_engine import btc_panel

FAST = replace(be.SETTINGS, samples=500)


def test_candidates_are_distinct_one_line_daily_rules() -> None:
    hashes = [c.rule.hash for c in g2.CANDIDATES]
    assert len(hashes) == len(set(hashes)) == 26
    assert all(c.logic and "\n" not in c.logic for c in g2.CANDIDATES)
    assert {c.rule.cadence for c in g2.CANDIDATES} == {"1d"}
    assert {c.rule.horizon for c in g2.CANDIDATES} <= {1, 3, 7, 14}  # labels that exist
    # btc_v2's hashes never collide with btc_v1's (the grammar is in the definition).
    v1 = BtcRule(g2.CANDIDATES[0].rule.conditions, "long", 14, "1d")
    assert v1.hash != g2.CANDIDATES[0].rule.hash


def test_registered_rules_come_from_the_candidates() -> None:
    assert set(g2.REGISTERED) <= {c.rule.hash for c in g2.CANDIDATES}
    assert [r.hash for r in g2.rules()] == list(g2.REGISTERED)


def test_definitions_round_trip_with_flags_and_dispatch_on_the_grammar() -> None:
    for cand in g2.CANDIDATES:
        back = g2.rule_from_definition(cand.rule.definition())
        assert back == cand.rule and back.hash == cand.rule.hash
        assert [type(c) for c in back.conditions] == [type(c) for c in cand.rule.conditions]
    v1 = BtcRule((Condition("ret_7d", 0.1),), "long", 7, "1d")
    assert type(g2.rule_from_definition(v1.definition())) is BtcRule


def test_flags_have_fixed_thresholds_and_no_neighbours() -> None:
    panel = pd.DataFrame(
        {
            "sma50_to_sma200": [-0.1, -0.1, 0.1, np.nan],
            "close_to_sma200": [-0.1, 0.1, -0.1, -0.1],
            "mvrv": [0.9, 1.0, 1.1, np.nan],
            "funding_7d": [g2.FUNDING_BASELINE_7D + 1e-9, g2.FUNDING_BASELINE_7D, -1e-6, np.nan],
            "premium_7d": [0.001, 0.0, -0.001, np.nan],
        }
    )
    flags = g2.add_flags(panel)
    assert flags["downtrend"].tolist() == [1, 0, 0, 0]  # NaN is not a downtrend
    assert flags["below_realized"].tolist() == [1, 0, 0, 0]
    assert flags["funding_hot"].tolist() == [1, 0, 0, 0]
    assert flags["funding_negative"].tolist() == [0, 0, 1, 0]
    assert flags["premium_positive"].tolist() == [1, 0, 0, 0]
    legs = (g2.leg("downtrend"), Condition("oi_chg_7d", 0.8))
    moved = grammar.neighbours(legs)
    assert moved == [(legs[0], Condition("oi_chg_7d", 0.7)), (legs[0], Condition("oi_chg_7d", 0.9))]
    th = grammar.Thresholds(np.array([0]), {("oi_chg_7d", 0.8): np.array([0.5])})
    x = {"downtrend": np.array([1.0, 0.0, 1.0]), "oi_chg_7d": np.array([0.6, 0.6, 0.4])}
    assert grammar.mask(th, np.zeros(3, dtype=int), x.__getitem__, legs).tolist() == [
        True, False, False
    ]  # fmt: skip


def synthetic_candidates() -> list[g2.Candidate]:
    def cand(legs: tuple[Condition, ...], side: str, h: int) -> g2.Candidate:
        return g2.Candidate(g2.BtcRuleV2(legs, side, h, "1d"), "test", "test")

    return [
        cand((Condition("fa", 0.9),), "long", 1),  # planted +5 %: detectable
        cand((Condition("fb", 0.9),), "long", 1),  # nothing planted
        cand((Condition("fa", 0.9), Condition("fb", 0.9), Condition("fd", 0.9)), "long", 1),
        cand((Condition("fa", 0.9),), "short", 1),  # the planted long, shorted
    ]


def test_power_table_separates_a_planted_effect_from_noise_and_rare_rules() -> None:
    panel = btc_panel("1d", 7, long=0.05)
    panel = panel.loc[(panel["decision_date"] < pd.Timestamp(bp.VALIDATION_START)).to_numpy()]
    table = bp.power_table(panel, synthetic_candidates(), family_size=250, s=FAST)
    assert table["detectable"].tolist() == [True, False, False, False]
    assert table["reason"].tolist()[1:] == ["power", "events", "mean <= 0"]
    first = table.iloc[0]
    # ~10 % of 2 192 discovery days fire; validation has 1 277 - 1 days.
    assert first["disc_events"] == pytest.approx(219, abs=40)
    assert first["val_expected_events"] == pytest.approx(
        first["disc_events"] / first["disc_available"] * 1276
    )
    assert first["se_val"] > first["se_disc"]  # fewer validation days than discovery
    assert first["power_own_family"] >= first["power"]  # a smaller family is easier
    assert table.attrs["family_size"] == 250


def test_power_reads_nothing_from_validation_on() -> None:
    con = duckdb.connect()
    con.execute("create schema staging; create schema marts")
    days = pd.date_range("2021-12-28", "2022-01-03", freq="D")
    features = pd.DataFrame({"decision_date": days.date})
    for c in bp.daily_columns():
        features[c] = 1.0
    con.register("f", features)
    con.execute("create table staging.int_btc__features_daily as select * from f")
    labels = pd.DataFrame(
        {
            "cadence": "1d",
            "decision_date": days.date,
            "horizon_hours": 24,
            "exit_time": [pd.Timestamp(d, tz="UTC") + pd.Timedelta(hours=25) for d in days],
            **{column: 0.01 for column in be.LABELS.values()},
        }
    )
    con.register("l", labels)
    con.execute("create table marts.fct_btc_forward_returns as select * from l")
    panel = bp.read_daily_panel(con, bp.VALIDATION_START, [1])
    assert bool(panel["decision_date"].max() == pd.Timestamp("2021-12-31"))
    assert bool(panel["exit_1"].max() < pd.Timestamp("2022-01-01", tz="UTC"))
    assert (
        np.isnan(panel["nl_1"].to_numpy(dtype=float)).sum() == 1
    )  # 12-31's label exits on 2022-01-01: unread
    assert {"downtrend", "funding_hot"} <= set(panel.columns)
