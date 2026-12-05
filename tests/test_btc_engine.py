"""BTC track grammar btc_v1 and its run through gates 1-5 (research/btc_engine.py)."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import replace
from datetime import date
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pytest

from research import btc_engine as be
from research import btc_grammar as g
from research import engine, grammar, ledger
from research.btc_grammar import BtcRule
from research.grammar import Condition
from tests import test_engine

FAST = replace(be.SETTINGS, samples=500, placebo_draws=100)
Q90 = 1.2815515655446004
COST = 0.0014
DISC_END = be.SETTINGS.validation_start


def btc_panel(cadence: str, seed: int, long: float = 0.0, short: float = 0.0) -> pd.DataFrame:
    """A synthetic BTC panel of the cadence on 2016-01 .. 2025-06: fa, fb iid per decision,
    fd and close_to_sma50 one value per day (the same days in both cadences). `long` adds
    to the gross return when fa > its q90, `short` takes it off when fa < its q10."""
    rng = np.random.default_rng(seed)
    step = "1D" if cadence == "1d" else "3h"
    start = pd.Timestamp("2016-01-01 00:07", tz="UTC")
    times = pd.date_range(start, pd.Timestamp("2025-06-30 23:59", tz="UTC"), freq=step)
    dates = times.tz_localize(None).normalize()
    days = pd.date_range("2016-01-01", "2025-06-30", freq="D")
    day_rng = np.random.default_rng(99)
    per_day = {f: pd.Series(day_rng.normal(size=len(days)), index=days) for f in ("fd", "c50")}
    n = len(times)
    panel = pd.DataFrame({"decision_time": times, "decision_date": dates})
    panel["fa"] = rng.normal(size=n)
    panel["fb"] = rng.normal(size=n)
    panel["fd"] = per_day["fd"].reindex(dates).to_numpy()
    panel[g.PLACEBO_REGIME] = per_day["c50"].reindex(dates).to_numpy()
    panel["symbol"] = grammar.HEDGE_SYMBOL
    for h in g.HORIZONS[cadence]:
        hours = h * g.HORIZON_HOURS[cadence]
        gross = (
            0.002
            + rng.normal(0, 0.02, n)
            + long * (panel["fa"] > Q90).to_numpy()
            - short * (panel["fa"] < -Q90).to_numpy()
        )
        panel[f"nl_{h}"] = gross - COST
        panel[f"ns_{h}"] = -gross - COST
        panel[f"mael_{h}"] = np.minimum(panel[f"nl_{h}"], 0) - 0.01
        panel[f"maes_{h}"] = np.minimum(panel[f"ns_{h}"], 0) - 0.01
        panel[f"mfel_{h}"] = np.maximum(panel[f"nl_{h}"], 0) + 0.01
        panel[f"mfes_{h}"] = np.maximum(panel[f"ns_{h}"], 0) + 0.01
        panel[f"cost_{h}"] = COST
        panel[f"exit_{h}"] = times + pd.Timedelta(minutes=53) + pd.Timedelta(hours=hours)
    return panel


def small_rules(cadence: str, features: tuple[str, ...] = ("fa", "fb")) -> list[BtcRule]:
    return [
        BtcRule((Condition(f, q),), side, h, cadence)
        for f in features
        for q in g.SINGLE_LEVELS
        for side in g.SIDES
        for h in g.HORIZONS[cadence]
    ]


@pytest.fixture(scope="module")
def planted() -> engine.Outcome:
    panels = {"1d": btc_panel("1d", 1, long=0.02), "3h": btc_panel("3h", 2, short=0.02)}
    return be.run(panels, small_rules("1d") + small_rules("3h"), {}, FAST)


# --- the grammar ----------------------------------------------------------------------


def test_btc_v1_has_the_pre_registered_rules() -> None:
    rules = g.rules()
    assert len(rules) == len({r.hash for r in rules}) == 3_360
    assert Counter(r.cadence for r in rules) == {"1d": 2_496, "3h": 864}
    assert Counter(r.side for r in rules) == {"long": 1_680, "short": 1_680}
    assert {r.horizon for r in g.rules("1d")} == {1, 3, 7, 14}
    assert {r.horizon for r in g.rules("3h")} == {4, 12, 24}
    singles = [r for r in rules if len(r.conditions) == 1]
    assert len(singles) == (20 * 4 * 8) + (12 * 4 * 6)
    for r in rules:
        if len(r.conditions) == 2:
            regime, leg = r.conditions
            assert regime.feature in g.REGIMES[r.cadence] and regime.q in g.REGIME_LEVELS
            assert leg.feature != regime.feature and leg.q in g.PAIR_LEVELS


def test_btc_rules_are_their_own_family() -> None:
    rules = g.rules()
    assert all(r.name == f"btc:{r.hash}" for r in rules)
    assert not {r.hash for r in rules} & {r.hash for r in grammar.grammar_rules()}
    rule = rules[-1]
    assert BtcRule.from_definition(rule.definition()) == rule
    assert rule.definition()["thresholds"] == "discovery_quantiles_v1"
    assert rules[0].text == "BTC 1d: ret_1d < q10 -> long 1d"
    assert rule.text.startswith("BTC 3h: ") and rule.text.endswith("-> short 24h")
    same_but_3h = replace(rules[0], cadence="3h")
    assert same_but_3h.hash != rules[0].hash


# --- thresholds, frames, the panel ----------------------------------------------------


def test_thresholds_come_from_discovery_only() -> None:
    panel = btc_panel("1d", 3)
    th = be.discovery_thresholds(panel, ["fa"], date(2016, 1, 1), DISC_END)
    inside = (panel["decision_date"] < pd.Timestamp(DISC_END)).to_numpy()
    expected = np.quantile(panel.loc[inside, "fa"], 0.9)
    assert np.allclose(th.values[("fa", 0.9)], expected)  # the same in every month
    assert len(th.values[("fa", 0.9)]) == len(
        np.unique(grammar.month_number(pd.Series(panel["decision_date"])))
    )
    poisoned = panel.copy()
    poisoned.loc[~inside, "fa"] = 100.0
    th2 = be.discovery_thresholds(poisoned, ["fa"], date(2016, 1, 1), DISC_END)
    assert np.array_equal(th.values[("fa", 0.9)], th2.values[("fa", 0.9)])
    poisoned.loc[inside, "fa"] = 100.0
    th3 = be.discovery_thresholds(poisoned, ["fa"], date(2016, 1, 1), DISC_END)
    assert th3.values[("fa", 0.9)][0] == 100.0


def test_a_feature_with_too_few_discovery_days_has_no_threshold() -> None:
    panel = btc_panel("3h", 3)
    late = panel["decision_date"] < pd.Timestamp("2021-01-02")  # 364 days left in discovery
    panel.loc[late, "fb"] = np.nan
    th = be.discovery_thresholds(panel, ["fa", "fb"], date(2016, 1, 1), DISC_END)
    assert np.isnan(th.values[("fb", 0.9)]).all()
    assert not np.isnan(th.values[("fa", 0.9)]).any()
    frame = be.BtcFrame(panel, th, date(2016, 1, 1), DISC_END, [4])
    assert not frame.mask((Condition("fb", 0.9),)).any()


@pytest.mark.parametrize(
    ("cadence", "h", "kept", "blanked"),
    [
        ("1d", 1, "2021-12-30 00:07", "2021-12-31 00:07"),
        ("1d", 14, "2021-12-17 00:07", "2021-12-18 00:07"),
        ("3h", 4, "2021-12-31 18:07", "2021-12-31 21:07"),
        ("3h", 24, "2021-12-30 21:07", "2021-12-31 00:07"),
    ],
)
def test_a_label_exiting_at_the_period_end_is_blanked(
    cadence: str, h: int, kept: str, blanked: str
) -> None:
    panel = btc_panel(cadence, 4)
    th = be.discovery_thresholds(panel, ["fa"], date(2016, 1, 1), DISC_END)
    frame = be.BtcFrame(panel, th, date(2016, 1, 1), DISC_END, g.HORIZONS[cadence])
    sub = frame.panel.set_index("decision_time")
    assert sub["decision_date"].max() == pd.Timestamp("2021-12-31")
    assert not np.isnan(sub.loc[pd.Timestamp(kept, tz="UTC"), f"nl_{h}"])
    assert np.isnan(sub.loc[pd.Timestamp(blanked, tz="UTC"), f"nl_{h}"])
    assert (sub.loc[sub[f"nl_{h}"].notna(), f"exit_{h}"] < pd.Timestamp(DISC_END, tz="UTC")).all()


def test_the_frame_has_every_attribute_of_the_engines() -> None:
    cross = engine.prepare(test_engine.synthetic_panel(1, symbols=3), test_engine.FEATURES)
    th = grammar.thresholds(cross, test_engine.FEATURES)
    reference = engine.Frame(cross, th, date(2020, 1, 1), date(2023, 7, 1), [1])
    panel = btc_panel("1d", 5)
    frame = be.BtcFrame(
        panel, be.discovery_thresholds(panel, ["fa"], date(2016, 1, 1), DISC_END),
        date(2016, 1, 1), DISC_END, [1],
    )  # fmt: skip
    assert set(vars(frame)) == set(vars(reference))
    assert len(np.unique(frame.symbol)) == frame.n  # concentration is per decision


def test_the_placebo_permutes_within_month_and_trend() -> None:
    panel = btc_panel("3h", 6)
    th = be.discovery_thresholds(panel, ["fa"], date(2016, 1, 1), DISC_END)
    frame = be.BtcFrame(panel, th, date(2016, 1, 1), DISC_END, [4])
    key = pd.DataFrame(
        {
            "group": frame.placebo_groups,
            "month": grammar.month_number(frame.panel["decision_date"]),
            "up": frame.panel[g.PLACEBO_REGIME] > 0,
        }
    )
    assert bool((key.groupby("group")[["month", "up"]].nunique() == 1).to_numpy().all())
    assert len(np.unique(frame.placebo_groups)) == len(key[["month", "up"]].drop_duplicates())


def warehouse(path: Path) -> None:
    con = duckdb.connect(str(path))
    con.execute("set TimeZone = 'UTC'; create schema staging; create schema marts")
    daily = dict.fromkeys((g.PLACEBO_REGIME, *g.REGIMES["1d"], *g.DAILY))
    con.execute(
        "create table staging.int_btc__features_daily as select d::date as decision_date, "
        + ", ".join(f"1.5 as {c}" for c in daily)
        + " from range(date '2025-06-10', date '2025-07-05', interval 1 day) t(d)"
    )
    con.execute(
        "create table staging.int_btc__features_3h as select "
        "(d + interval 7 minute)::timestamptz as decision_time, d::date as decision_date, "
        + ", ".join(f"2.5 as {c}" for c in g.INTRADAY)
        + " from range(timestamp '2025-06-10', timestamp '2025-07-05', interval 3 hour) t(d)"
    )
    rows = []
    for cadence, step in (("1d", 24), ("3h", 3)):
        for k in range(25 * 24 // step):
            t = pd.Timestamp("2025-06-10 00:07", tz="UTC") + pd.Timedelta(hours=step * k)
            for h in g.HORIZONS[cadence]:
                hours = h * g.HORIZON_HOURS[cadence]
                exit_time = t + pd.Timedelta(minutes=53, hours=hours)
                rows.append((cadence, t, t.date(), hours, exit_time, 0.01, -0.01, -0.02))
    labels = pd.DataFrame(
        rows, columns=["cadence", "decision_time", "decision_date", "horizon_hours",
                       "exit_time", "net_return_long", "net_return_short", "mae_long"],
    )  # fmt: skip
    labels = labels.assign(mae_short=-0.02, mfe_long=0.02, mfe_short=0.02, cost_return=COST)
    con.register("labels", labels)
    con.execute("create table marts.fct_btc_forward_returns as select * from labels")
    con.close()


@pytest.mark.parametrize("cadence", g.CADENCES)
def test_the_panel_reads_nothing_of_the_holdout(tmp_path: Path, cadence: str) -> None:
    warehouse(tmp_path / "w.duckdb")
    with engine.connect(tmp_path / "w.duckdb") as con:
        panel = be.read_panel(con, cadence, end=date(2025, 7, 1))
    assert bool(panel["decision_date"].max() == pd.Timestamp("2025-06-30"))
    cut = pd.Timestamp("2025-07-01", tz="UTC")
    for h in g.HORIZONS[cadence]:
        assert bool((panel[f"exit_{h}"].dropna() < cut).all())
        has_label = panel[f"nl_{h}"].notna()
        assert bool(has_label.any()) and bool((has_label == panel[f"exit_{h}"].notna()).all())
        exits = panel["decision_time" if cadence == "3h" else "decision_date"]
        assert int(has_label.to_numpy().sum()) < len(exits)  # the last ones exit in the holdout
    assert bool((panel["close_to_sma200"] == 1.5).all())
    assert bool((panel[g.PLACEBO_REGIME] == 1.5).all())
    if cadence == "3h":
        assert bool((panel["ret_3h"] == 2.5).all())
        assert bool(panel["decision_time"].is_monotonic_increasing)


# --- gates ----------------------------------------------------------------------------


def test_planted_long_and_short_survive_and_nothing_else(planted: engine.Outcome) -> None:
    by_side = {(s["cadence"], s["side"]) for s in planted.survivors}
    assert by_side == {("1d", "long"), ("3h", "short")}
    for s in planted.survivors:
        (leg,) = BtcRule.from_definition(s["definition"]).conditions
        assert leg.feature == "fa"
        assert (leg.q >= 0.8) if s["side"] == "long" else (leg.q <= 0.2)
        assert s["perp_events"] >= FAST.min_events and s["perp_mean"] > 0
        assert s["full_period"]["mean_excess"] > 0
        assert s["placebo_p"] < 0.05 and s["bh_q"] < 0.05
    assert planted.funnel["records"] == planted.funnel["grammar_rules"] == 64 + 48


def test_noise_with_drift_passes_discovery_and_nothing_survives() -> None:
    panels = {"1d": btc_panel("1d", 7), "3h": btc_panel("3h", 8)}
    outcome = be.run(panels, small_rules("1d") + small_rules("3h"), {}, FAST)
    assert outcome.funnel["gate1"] > 0
    assert outcome.survivors == []


def test_validation_blocks_are_in_days() -> None:
    assert be.horizon_days(BtcRule((), "long", 24, "3h")) == 1
    assert be.horizon_days(BtcRule((), "long", 4, "3h")) == 1
    assert be.horizon_days(BtcRule((), "long", 14, "1d")) == 14


def test_the_perpetual_era_check_reads_only_decisions_from_2020() -> None:
    panel = btc_panel("1d", 9)
    perp = (panel["decision_date"] >= pd.Timestamp("2020-01-01")).to_numpy()
    panel.loc[perp, "nl_7"] = -0.01
    panel.loc[~perp, "nl_7"] = 0.05
    th = be.discovery_thresholds(panel, ["fa"], date(2016, 1, 1), DISC_END)
    full = be.BtcFrame(panel, th, date(2016, 1, 1), date(2025, 7, 1), [7])
    rule = BtcRule((Condition("fa", 0.9),), "long", 7, "1d")
    era = be.perpetual_era(full, rule)
    assert era["perp_mean"] == pytest.approx(-0.01)
    assert not be.passes_perpetual(era, FAST)
    panel.loc[perp, "nl_7"] = 0.01
    full = be.BtcFrame(panel, th, date(2016, 1, 1), date(2025, 7, 1), [7])
    assert be.passes_perpetual(be.perpetual_era(full, rule), FAST)
    assert not be.passes_perpetual({"perp_events": 29, "perp_mean": 0.01}, FAST)


def test_rules_of_both_cadences_on_the_same_days_and_side_are_one_bet() -> None:
    full = {}
    for c in g.CADENCES:
        panel = btc_panel(c, 10)
        th = be.discovery_thresholds(panel, ["fd"], date(2016, 1, 1), DISC_END)
        full[c] = be.BtcFrame(panel, th, date(2016, 1, 1), date(2025, 7, 1), g.HORIZONS[c])
    hot = (Condition("fd", 0.9),)
    daily_long = BtcRule(hot, "long", 3, "1d")
    rules = [daily_long, BtcRule(hot, "long", 12, "3h"), BtcRule(hot, "short", 12, "3h")]
    kept = be.across_cadences(rules, full, 0.5)
    assert kept == [daily_long, rules[2]]
    other = BtcRule((Condition("fd", 0.1),), "long", 12, "3h")
    assert be.across_cadences([daily_long, other], full, 0.5) == [daily_long, other]


def test_every_btc_rule_is_counted_once_and_never_rescored(tmp_path: Path) -> None:
    ledger_path, engine_dir = tmp_path / "hypothesis_log.jsonl", tmp_path / "btc_engine"
    ledger.record(["rule:abc"], "engine", "old", ledger_path)  # the main family stays
    panels = {"1d": btc_panel("1d", 7), "3h": btc_panel("3h", 8)}
    first = small_rules("1d", ("fa",))
    for i, rules in enumerate([first, first, first + small_rules("3h", ("fa",))]):
        outcome = be.run(panels, rules, be.read_results(engine_dir), FAST)
        be.record_run(outcome, rules, f"run{i}", FAST, {}, engine_dir, ledger_path)
    entries = ledger.read(ledger_path)
    btc = [e for e in entries if e["kind"] == "btc_engine"]
    assert len(btc) == len({e["name"] for e in btc}) == len(first) + 24 == 32 + 24
    assert all(e["name"].startswith("btc:") for e in btc) and entries[0]["name"] == "rule:abc"
    results = [json.loads(x) for x in (engine_dir / "results.jsonl").read_text().splitlines()]
    assert len(results) == len(btc) and {r["grammar"] for r in results} == {"btc_v1"}
    manifest = json.loads((engine_dir / "run1" / "manifest.json").read_text())
    assert manifest["funnel"]["evaluated_now"] == 0
    assert manifest["grammar"] == "btc_v1" and manifest["settings"]["end"] == "2025-07-01"
    assert set(manifest["funnel_by"]) == {"1d/long", "1d/short"}
