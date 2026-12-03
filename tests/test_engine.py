"""The hypothesis engine: a planted rule passes gates 1-5, noise does not; no look-ahead in
the thresholds, no period reads the next; every rule is counted once in the ledger and BH
runs over every rule that ever reached gate 3."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from research import engine, grammar, ledger, stats
from research.grammar import Condition, Rule

FEATURES = ("fa", "fb", "fc", "mkt")
HORIZONS = (1, 7)
FAST = engine.Settings(samples=500, placebo_draws=100)
PLANTED = Rule((Condition("fa", 0.9),), "long", 7)
Q90 = 1.2815515655446004  # of the standard normal


def synthetic_panel(seed: int, plant: float = 0.0, symbols: int = 30) -> pd.DataFrame:
    """Features iid N(0, 1) (mkt: one value per day), returns with a common day shock.
    Long and short labels of a horizon share the gross return; the drift puts noise rules
    on both sides of zero. `plant` adds to the gross return when fa > its q90."""
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2019-10-01", "2025-08-31", freq="D")
    n_days = len(dates)
    panel = pd.DataFrame(
        {
            "decision_date": np.repeat(dates, symbols),
            "symbol": np.tile([f"S{i:02d}USDT" for i in range(symbols)], n_days),
        }
    )
    n = len(panel)
    for f in ("fa", "fb", "fc"):
        panel[f] = rng.normal(size=n)
    panel["mkt"] = np.repeat(rng.normal(size=n_days), symbols)
    panel["btc_close_to_sma50"] = np.repeat(rng.normal(size=n_days), symbols)
    cost = 0.0004
    for h in HORIZONS:
        day_shock = np.repeat(rng.normal(0, 0.01, n_days), symbols)
        gross = 0.0004 + day_shock + rng.normal(0, 0.03, n) + plant * (panel["fa"] > Q90)
        panel[f"nl_{h}"] = gross - cost
        panel[f"ns_{h}"] = -gross - cost
        panel[f"mael_{h}"] = np.minimum(panel[f"nl_{h}"], 0) - 0.02
        panel[f"maes_{h}"] = np.minimum(panel[f"ns_{h}"], 0) - 0.02
        panel[f"mfel_{h}"] = np.maximum(panel[f"nl_{h}"], 0) + 0.02
        panel[f"mfes_{h}"] = np.maximum(panel[f"ns_{h}"], 0) + 0.02
        panel[f"cost_{h}"] = cost
    return panel


def small_grammar(features: tuple[str, ...] = FEATURES) -> list[Rule]:
    return grammar.rules(features, horizons=HORIZONS)


@pytest.fixture(scope="module")
def planted() -> engine.Outcome:
    return engine.run(synthetic_panel(1, plant=0.01), small_grammar(), {}, FAST)


@pytest.fixture(scope="module")
def noise() -> engine.Outcome:
    return engine.run(synthetic_panel(2), small_grammar(), {}, FAST)


def test_the_planted_rule_passes_every_gate(planted: engine.Outcome) -> None:
    table = planted.table.set_index("hash")
    assert table.loc[PLANTED.hash, "passed"] == 2
    assert table.loc[PLANTED.hash, ["gate3", "gate4"]].all()
    # Gate 5 keeps one rule per event set: the planted conditions survive (at the horizon
    # with the best validation p), the other horizon is the same bet.
    kept = [s["definition"] for s in planted.survivors]
    assert any(d["conditions"] == [["fa", 0.9]] and d["side"] == "long" for d in kept)
    assert planted.funnel["gate5"] < planted.funnel["gate4"]
    # Survivors are the planted situation (fa high, long), at most one false discovery.
    planted_like = [
        d for d in kept if d["side"] == "long" and {"fa"} & {f for f, _ in d["conditions"]}
    ]
    assert len(kept) - len(planted_like) <= 1


def test_noise_reaches_validation_and_nothing_passes(noise: engine.Outcome) -> None:
    assert noise.funnel["gate2"] > 0  # the family BH judges is not empty
    assert noise.funnel["gate3"] == 0
    assert noise.survivors == []


def test_every_rule_has_a_first_evaluation(planted: engine.Outcome) -> None:
    rules = small_grammar()
    assert {r["hash"] for r in planted.new_records} == {r.hash for r in rules}
    by_hash = {r["hash"]: r for r in planted.new_records}
    assert by_hash[PLANTED.hash]["reason"] is None
    reached = [r for r in planted.new_records if r["passed"] == 2]
    assert all(r["val_p"] is not None for r in reached)
    assert all(r.get("val_p") is None for r in planted.new_records if r["passed"] < 2)


# --- look-ahead -------------------------------------------------------------------------


def test_thresholds_read_only_months_before() -> None:
    panel = engine.prepare(synthetic_panel(3), FEATURES)
    cut = pd.Timestamp("2022-12-15")  # mid-month: the month's own rows must not count
    full = grammar.thresholds(panel, FEATURES)
    early = grammar.thresholds(panel.loc[panel["decision_date"] < cut], FEATURES)
    for key, values in early.values.items():
        np.testing.assert_array_equal(values, full.values[key][: len(values)])
    # Defined after MIN_HISTORY_DAYS days of history: October and November 2019 -> December.
    first = full.months[~np.isnan(full.values[("fa", 0.9)])][0]
    assert divmod(int(first), 12) == (2019, 11)


def test_thresholds_follow_the_history() -> None:
    panel = engine.prepare(synthetic_panel(3), FEATURES)
    th = grammar.thresholds(panel, FEATURES)
    month = int(np.flatnonzero(th.months == 2022 * 12 + 5)[0])
    history = panel.loc[panel["decision_date"] < "2022-06-01", "fa"]
    assert th.values[("fa", 0.9)][month] == pytest.approx(np.quantile(history, 0.9))


def poison(panel: pd.DataFrame, start: date, after: bool) -> pd.DataFrame:
    """Labels whose exit reaches `start` (and, if `after`, every label decided from it on)
    set to a huge gain with no drawdown."""
    out = panel.copy()
    cut = pd.Timestamp(start)
    for h in HORIZONS:
        crossing = (out["decision_date"] < cut) & (
            out["decision_date"] + pd.Timedelta(days=h) >= cut
        )
        if after:
            crossing |= out["decision_date"] >= cut
        out.loc[crossing, [f"nl_{h}", f"ns_{h}"]] = 5.0
        out.loc[crossing, [f"mael_{h}", f"maes_{h}"]] = 0.0
    return out


def test_discovery_never_reads_labels_exiting_in_validation() -> None:
    base = synthetic_panel(4, plant=0.01)
    a = engine.run(base, small_grammar(), {}, FAST)
    b = engine.run(poison(base, FAST.validation_start, after=False), small_grammar(), {}, FAST)
    # Gates 1-3 see nothing (the placebo spans both periods and may read them).
    assert a.new_records == b.new_records


def test_nothing_reads_labels_exiting_after_the_last_period() -> None:
    base = synthetic_panel(4, plant=0.01)
    a = engine.run(base, small_grammar(), {}, FAST)
    b = engine.run(poison(base, FAST.end, after=True), small_grammar(), {}, FAST)
    pd.testing.assert_frame_equal(a.table, b.table)
    assert a.survivors == b.survivors


# --- the multiple-testing count -------------------------------------------------------


def test_bh_family_is_every_rule_that_ever_reached_gate_3() -> None:
    records = [{"hash": "new", "val_p": 0.01}]
    assert engine.gate3(records, 0.05)["new"] < 0.05
    old = [{"hash": f"old{i}", "val_p": 0.5} for i in range(99)] + [{"hash": "x", "val_p": None}]
    assert engine.gate3(records + old, 0.05)["new"] == pytest.approx(0.5)
    assert len(engine.gate3(records + old, 0.05)) == 100


def test_known_records_join_the_family_and_are_not_scored_again() -> None:
    panel = synthetic_panel(1, plant=0.01)
    first = engine.run(panel, small_grammar(("fa", "fb")), {}, FAST)
    known = {r["hash"]: r for r in first.new_records}
    second = engine.run(panel, small_grammar(), known, FAST)
    assert second.funnel["evaluated_now"] == len(small_grammar()) - len(known)
    assert {r["hash"] for r in second.new_records}.isdisjoint(known)
    reached = sum(r["passed"] == 2 for r in [*known.values(), *second.new_records])
    assert second.funnel["bh_family"] == reached
    assert second.table.set_index("hash").loc[PLANTED.hash, "gate4"]


def test_every_grammar_rule_is_counted_once_in_the_ledger(tmp_path: Path) -> None:
    ledger_path = tmp_path / "hypothesis_log.jsonl"
    engine_dir = tmp_path / "engine"
    panel = synthetic_panel(2)
    rules = small_grammar(("fa", "fb"))
    for i, grammar_rules in enumerate([rules, rules, small_grammar()]):
        known = engine.read_results(engine_dir)
        outcome = engine.run(panel, grammar_rules, known, FAST)
        engine.record_run(
            outcome, grammar_rules, f"run{i}", date(2026, 11, 29), FAST, {},
            engine_dir, ledger_path,
        )  # fmt: skip
    entries = ledger.read(ledger_path)
    names = [e["name"] for e in entries]
    assert len(names) == len(set(names)) == len(small_grammar())
    assert {e["kind"] for e in entries} == {"engine"}
    results = (engine_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(results) == len(small_grammar())
    manifest = json.loads((engine_dir / "run2" / "manifest.json").read_text())
    assert manifest["funnel"]["evaluated_now"] == len(small_grammar()) - len(rules)
    assert engine.ran_in_week(date(2026, 11, 29), engine_dir)
    assert not engine.ran_in_week(date(2026, 12, 6), engine_dir)


# --- pieces ---------------------------------------------------------------------------


def test_the_engines_week_starts_on_sunday() -> None:
    assert engine.week_of(date(2026, 11, 29)) == date(2026, 11, 29)  # Sunday
    assert engine.week_of(date(2026, 12, 5)) == date(2026, 11, 29)  # Saturday
    assert engine.week_of(date(2026, 12, 6)) == date(2026, 12, 6)


def test_event_cost_is_the_larger_of_the_model_and_the_book() -> None:
    panel = pd.DataFrame(
        {
            "nl_7": [0.01, 0.01, 0.01, np.nan],
            "ns_7": [-0.02, -0.02, -0.02, np.nan],
            "cost_7": [0.002, 0.002, 0.002, np.nan],
            "depth_side_1pct": [1_000_000.0, 50_000.0, np.nan, 50_000.0],
        }
    )
    out = engine.apply_event_costs(panel, [7])
    # Deep book: 2 x (5 + 0.5) bps < the model's 20 bps. Thin: 2 x (5 + 10) bps = 30 bps.
    np.testing.assert_allclose(out["cost_7"][:3], [0.002, 0.003, 0.002])
    np.testing.assert_allclose(out["nl_7"][:3], [0.01, 0.009, 0.01])
    np.testing.assert_allclose(out["ns_7"][:3], [-0.02, -0.021, -0.02])
    assert out[["nl_7", "ns_7", "cost_7"]].iloc[3].isna().all()


def test_cost_constants_match_the_labels() -> None:
    project = (Path(__file__).resolve().parents[1] / "dbt" / "dbt_project.yml").read_text()
    assert re.search(rf"taker_fee_bps:\s*{engine.TAKER_FEE_BPS}\b", project)
    assert re.search(rf"slippage_order_usd:\s*{engine.ORDER_USD}\b", project)


def test_robustness_rejects_a_peak_and_concentration() -> None:
    panel = engine.prepare(synthetic_panel(5), FEATURES)
    th = grammar.thresholds(panel, FEATURES)
    s = FAST
    # The q90 tail pays, its neighbour q95 loses: a peak, not a plateau.
    q90 = panel["fa"] > Q90
    q95 = panel["fa"] > 1.6448536269514722
    peak = panel.copy()
    peak.loc[q90 & ~q95, "nl_7"] += 0.05
    peak.loc[q95, "nl_7"] -= 0.05
    frame = engine.Frame(engine.prepare(peak, FEATURES), th, s.discovery_start,
                         s.validation_start, HORIZONS)  # fmt: skip
    assert engine.gate2(frame, PLANTED, s) == "neighbour"
    # All the profit from one contract.
    lucky = panel.copy()
    lucky.loc[panel["symbol"] == "S00USDT", ["nl_7"]] += 0.5
    frame = engine.Frame(engine.prepare(lucky, FEATURES), th, s.discovery_start,
                         s.validation_start, HORIZONS)  # fmt: skip
    rule = Rule((Condition("fb", 0.8),), "long", 7)
    assert engine.gate2(frame, rule, s) == "concentration"


def test_deduplication_keeps_one_rule_per_event_set_and_per_situation() -> None:
    panel = engine.prepare(synthetic_panel(6), FEATURES)
    th = grammar.thresholds(panel, FEATURES)
    frame = engine.Frame(panel, th, date(2020, 1, 1), date(2025, 7, 1), HORIZONS)
    a = Rule((Condition("fa", 0.9),), "long", 7)
    same_events = Rule((Condition("fa", 0.9),), "long", 1)
    # Other coins (fb high among fa high) on almost every day of a: the same days, one bet.
    same_days = Rule((Condition("fa", 0.8), Condition("fb", 0.8)), "long", 7)
    # The whole market on one day in ten: few of a's days, a bet of its own.
    other_days = Rule((Condition("mkt", 0.9),), "long", 7)
    other_side = Rule((Condition("fc", 0.1),), "short", 7)
    rules = [a, same_events, same_days, other_days, other_side]
    assert engine.deduplicate(frame, rules, 0.5, 0.5) == [a, other_days, other_side]
    # Without the day check, only the identical event set goes.
    assert engine.deduplicate(frame, rules, 0.5, 1.0) == [a, same_days, other_days, other_side]


def test_excess_separates_selection_from_market_timing(planted: engine.Outcome) -> None:
    panel = engine.prepare(synthetic_panel(1, plant=0.01), FEATURES)
    th = grammar.thresholds(panel, FEATURES)
    full = engine.Frame(panel, th, date(2020, 1, 1), date(2025, 7, 1), HORIZONS)
    picked = engine.summary(full, PLANTED)  # beats the day's other members
    assert picked["mean_excess"] == pytest.approx(0.009, abs=0.002)
    timing = engine.summary(full, Rule((Condition("mkt", 0.9),), "long", 7))  # the market
    assert timing["mean_excess"] == pytest.approx(0.0, abs=1e-12)
    assert picked["mfe_median"] > 0


def test_family_prior_shrinks_a_rule_toward_the_family() -> None:
    prior = {"mean": 0.01, "sd": 0.01, "hit_alpha": 30.0, "hit_beta": 30.0}
    # Validation mean 0.05 with standard error 0.01: weight 1/2, halfway to the family.
    record = {"val_mean": 0.05, "val_ci_low": 0.05 - 0.01959964, "val_ci_high": 0.05 + 0.01959964}
    post = engine.posterior(record, (0.7, 40), prior)
    assert post["mean"] == pytest.approx(0.03)
    assert post["sd"] == pytest.approx(0.01 * np.sqrt(0.5))
    assert post["p_hit"] == pytest.approx((30 + 28) / (60 + 40))
    assert post["p_edge"] == pytest.approx(engine.normal_cdf(0.03 / (0.01 * np.sqrt(0.5))))


def test_survivors_carry_the_posterior(planted: engine.Outcome) -> None:
    assert planted.prior is not None and planted.prior["rules"] == planted.funnel["bh_family"]
    for survivor in planted.survivors:
        post = survivor["posterior"]
        assert post["mean"] < survivor["val_mean"]  # shrunk toward the family
        assert post["p_edge"] > 0.95


def test_placebo_permutes_within_contract_month_and_regime() -> None:
    groups = np.array([0, 1, 0, 1, 2, 0, 2])
    perm = stats.permutation_within(groups, np.random.default_rng(0))
    assert sorted(perm) == list(range(len(groups)))
    assert (groups[perm] == groups).all()


def test_benjamini_hochberg_known_case() -> None:
    adjusted = stats.benjamini_hochberg([0.01, 0.04, 0.03, 0.005, np.nan])
    np.testing.assert_allclose(adjusted[:4], [0.02, 0.04, 0.04, 0.02])
    assert np.isnan(adjusted[4])


def test_rule_hash_is_its_definition() -> None:
    rule = Rule((Condition("fa", 0.2), Condition("fb", 0.8)), "short", 3)
    assert Rule.from_definition(json.loads(json.dumps(rule.definition()))) == rule
    assert rule.hash != replace(rule, horizon=7).hash
    assert len(grammar.rules()) == len(grammar.condition_sets()) * 2 * 4


def test_a_gate_3_rule_without_validation_events_stays_out_of_the_prior() -> None:
    silent = Rule((Condition("fb", 0.9), Condition("fc", 0.9)), "short", 1)
    record = {
        "hash": silent.hash, "name": silent.name, "text": silent.text,
        "definition": silent.definition(), "passed": 2, "reason": None,
        "val_events": 0, "val_days": 0, "val_mean": None, "val_p": 1.0,
    }  # fmt: skip
    outcome = engine.run(synthetic_panel(2), small_grammar(), {silent.hash: record}, FAST)
    assert outcome.funnel["bh_family"] == outcome.prior["rules"] + 1  # type: ignore[index]
