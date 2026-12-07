"""Candidates of the hypothesis engine: registration, the chained daily log written before the
entry, missed days, outcomes, gates 6-7 and the message section."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from research.grammar import Condition, Rule
from signals import candidates

RULE = Rule((Condition("fa", 0.9),), "long", 7)
PRIOR = {
    "mean": 0.03,
    "sd": 0.01,
    "p_edge": 0.9986501019683699,
    "hit_alpha": 33.0,
    "hit_beta": 27.0,
    "p_hit": 0.55,
}
HISTORY = {
    "events": 5934, "days": 297, "mean_net": 0.059, "median_net": 0.035, "hit_rate": 0.67,
    "mean_excess": -0.004, "mae_p10": -0.143, "mfe_median": 0.104,
}  # fmt: skip
REGISTERED = date(2026, 11, 29)


def survivor(rule: Rule = RULE) -> dict:
    return {
        "hash": rule.hash, "text": rule.text, "definition": rule.definition(),
        "full_period": HISTORY, "posterior": PRIOR,
    }  # fmt: skip


def registered(tmp_path: Path, rules: list[Rule] | None = None) -> Path:
    directory = tmp_path / "candidates"
    survivors = [survivor(r) for r in (rules or [RULE])]
    candidates.register(survivors, "run0", REGISTERED, directory / "registry.jsonl")
    return directory


def features(end: date, symbols: int = 20, seed: int = 0) -> pd.DataFrame:
    """fa ~ N(0, 1) per member and day from 2026-07-01; turnover rank = member number."""
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2026-07-01", end, freq="D")
    frame = pd.DataFrame(
        {
            "decision_date": np.repeat(dates, symbols),
            "symbol": np.tile([f"S{i:02d}USDT" for i in range(symbols)], len(dates)),
            "turnover_rank": np.tile(np.arange(1, symbols + 1), len(dates)),
        }
    )
    frame["fa"] = rng.normal(size=len(frame))
    return frame


def no_labels() -> pd.DataFrame:
    return pd.DataFrame({"decision_date": pd.to_datetime([]), "symbol": pd.Series([], dtype=str)})


def at(day: date, hour: int, minute: int = 20) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC)


def test_a_survivor_registers_once(tmp_path: Path) -> None:
    path = tmp_path / "registry.jsonl"
    assert len(candidates.register([survivor()], "run0", REGISTERED, path)) == 1
    assert candidates.register([survivor()], "run1", date(2026, 12, 6), path) == []
    (entry,) = candidates.read_registry(path)
    assert entry["registered_on"] == "2026-11-29" and entry["run_id"] == "run0"
    assert candidates.first_day(candidates.read_registry(path)) == date(2026, 11, 30)


def test_entries_are_logged_once_before_the_entry_and_chained(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    day = date(2026, 11, 30)
    panel = features(day)
    result = candidates.run_day(at(day, 0), directory, panel, no_labels(), {})
    assert result.document is not None and result.late == []
    (rule,) = result.document["rules"]
    expected = candidates.todays_entries(panel, [RULE], day)[0]
    assert rule["entries"] == expected and expected  # fa above its q90: some of 20 members
    assert rule["status"] == candidates.ENTRIES and rule["p_edge"] == PRIOR["p_edge"]
    assert rule["expected_net"] == PRIOR["mean"]  # what the monitor calibrates against
    assert [e["turnover_rank"] for e in expected] == sorted(e["turnover_rank"] for e in expected)
    # A later run of the day logs nothing new and quotes the same file.
    again = candidates.run_day(at(day, 3), directory, panel, no_labels(), {})
    assert again.document == result.document
    assert (
        candidates.verify(
            directory / "log", candidates.read_registry(directory / "registry.jsonl")
        )[0]
        == day
    )
    status = json.loads((directory / "status.json").read_text())
    assert status["rules"][0]["state"] == candidates.CANDIDATE
    assert len(status["entries"]) == len(expected)
    assert not any(e["closed"] for e in status["entries"])
    assert {e["expected_net"] for e in status["entries"]} == {PRIOR["mean"]}


def test_days_without_a_run_before_the_entry_are_logged_as_missed(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    day = date(2026, 12, 2)
    result = candidates.run_day(at(day, 0), directory, features(day), no_labels(), {})
    assert result.late == [date(2026, 11, 30), date(2026, 12, 1)]
    assert result.document is not None and result.document["rules"][0]["status"] == "entries"
    # The next day's only run comes after its entry.
    late = candidates.run_day(at(day + timedelta(1), 2), directory, None, no_labels(), {})
    assert late.late == [date(2026, 12, 3)]
    assert late.document is not None and late.document["rules"][0]["status"] == "missed"


def test_incomplete_features_before_the_entry_wait(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    result = candidates.run_day(at(date(2026, 11, 30), 0), directory, None, no_labels(), {})
    assert result.document is None and result.late == []
    assert not (directory / "log").exists()


def test_entries_found_after_the_entry_time_are_not_logged(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    day = date(2026, 11, 30)
    slow = candidates.run_day(  # started at 00:59, done after 01:00
        at(day, 0, 59), directory, features(day), no_labels(), {}, clock=lambda: at(day, 1, 0)
    )
    assert slow.document is None and not (directory / "log").exists()
    after = candidates.run_day(at(day, 3), directory, features(day), no_labels(), {})
    assert after.document is not None and after.document["rules"][0]["status"] == "missed"


def test_a_changed_log_file_stops_the_record(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    for day in (date(2026, 11, 30), date(2026, 12, 1)):
        candidates.run_day(at(day, 0), directory, features(day), no_labels(), {})
    first = directory / "log" / "2026-11-30.json"
    first.write_bytes(first.read_bytes().replace(b'"symbol": "S', b'"symbol": "X'))
    with pytest.raises(candidates.CandidateError, match="chain broken"):
        candidates.run_day(at(date(2026, 12, 2), 0), directory, None, no_labels(), {})


def test_rules_registered_later_join_from_their_next_day(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    candidates.run_day(
        at(date(2026, 11, 30), 0), directory, features(date(2026, 11, 30)), no_labels(), {}
    )
    other = Rule((Condition("fa", 0.1),), "short", 3)
    candidates.register([survivor(other)], "run1", date(2026, 11, 30), directory / "registry.jsonl")
    day = date(2026, 12, 1)
    result = candidates.run_day(at(day, 0), directory, features(day), no_labels(), {})
    assert result.document is not None
    assert {r["hash"] for r in result.document["rules"]} == {RULE.hash, other.hash}


def test_todays_entries_read_no_later_rows() -> None:
    day = date(2026, 11, 30)
    later = features(day + timedelta(days=40))
    assert candidates.todays_entries(later, [RULE], day) == candidates.todays_entries(
        later.loc[later["decision_date"].to_numpy() <= np.datetime64(day, "ns")], [RULE], day
    )


def test_outcomes_take_the_side_and_horizon_of_the_entry() -> None:
    entries = pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2026-11-30", "2026-11-30", "2026-12-01"]),
            "hash": "h", "symbol": ["A", "B", "A"], "side": ["long", "short", "long"],
            "horizon": [7, 3, 7], "p_edge": 0.9, "p_hit": 0.6, "turnover_rank": 1,
        }
    )  # fmt: skip
    labels = pd.DataFrame(
        {
            "decision_date": pd.to_datetime(["2026-11-30", "2026-11-30"]),
            "symbol": ["A", "B"], "nl_7": [0.05, 0.9], "ns_3": [0.9, -0.02],
            "mael_7": [-0.1, 0.0], "maes_3": [0.0, -0.04], "mfel_7": [0.2, 0.0],
            "mfes_3": [0.0, 0.03],
        }
    )  # fmt: skip
    out = candidates.outcomes(entries, labels)
    assert out["net"].tolist()[:2] == [0.05, -0.02] and np.isnan(out["net"].iloc[2])
    assert out["mae"].tolist()[:2] == [-0.1, -0.04]
    assert out["closed"].tolist() == [True, True, False]


def closed_trades(nets: list[float], start: date, per_day: int = 1) -> pd.DataFrame:
    days = [pd.Timestamp(start + timedelta(days=i // per_day)) for i in range(len(nets))]
    return pd.DataFrame({"decision_date": days, "net": nets})


def registration() -> dict:
    """A line of the registry."""
    s = survivor()
    return {
        "hash": s["hash"], "text": s["text"], "definition": s["definition"],
        "registered_on": REGISTERED.isoformat(), "history": HISTORY, "posterior": PRIOR,
    }  # fmt: skip


def test_gate_6_kills_a_losing_rule_and_the_kill_is_final() -> None:
    losing = closed_trades([-0.05] * 30 + [0.2] * 60, date(2026, 12, 1))
    state = candidates.rule_state(registration(), losing, date(2027, 6, 1), None)
    assert state.state == candidates.KILLED
    assert state.since == date(2026, 12, 20)  # the 20th trade day; later gains do not revive it


def test_gate_6_needs_trades_days_and_probability_before_promotion() -> None:
    rng = np.random.default_rng(1)
    winning = closed_trades(list(0.03 + rng.normal(0, 0.02, 120)), date(2026, 12, 1))
    early = candidates.rule_state(registration(), winning, date(2027, 3, 31), None)
    assert early.state == candidates.CANDIDATE and early.trade_days == 120  # 122 days
    ready = candidates.rule_state(registration(), winning, date(2027, 6, 1), None)
    assert ready.state == candidates.READY and ready.posterior["p_edge"] >= 0.95
    signal = candidates.rule_state(registration(), winning, date(2027, 6, 1), date(2027, 6, 1))
    assert signal.state == candidates.SIGNAL


def test_gate_6_readiness_needs_the_forward_record_alone_too() -> None:
    # A weak forward edge: the registration prior carries it past 0.95, the record alone not.
    rng = np.random.default_rng(1)
    weak = closed_trades(list(0.005 + rng.normal(0, 0.04, 120)), date(2026, 12, 1))
    state = candidates.rule_state(registration(), weak, date(2027, 6, 1), None)
    assert state.posterior["p_edge"] >= candidates.PROMOTE_P
    assert state.forward_p_edge < candidates.PROMOTE_P
    assert state.state == candidates.CANDIDATE


def test_gate_6_kills_on_the_forward_record_alone_under_a_strong_prior() -> None:
    # The prior of a real registration (mean 5.5 %, sd 1.4 %) still reads P 0.61 at the
    # 20th trade day of a -3 % record; the record alone is far below 0.05.
    strong = registration() | {"posterior": PRIOR | {"mean": 0.055, "sd": 0.0139}}
    rng = np.random.default_rng(1)
    losing = closed_trades(list(-0.03 + rng.normal(0, 0.12, 120)), date(2026, 12, 1))
    state = candidates.rule_state(strong, losing, date(2027, 6, 1), None)
    assert state.state == candidates.KILLED and state.since == date(2026, 12, 20)
    assert state.posterior["p_edge"] > candidates.KILL_P
    assert state.forward_p_edge < candidates.FORWARD_KILL_P


def test_gate_7_demotes_a_signal_whose_last_90_days_lose() -> None:
    nets = [0.03] * 120 + [-0.06] * 60
    trades = closed_trades(nets, date(2026, 12, 1))
    promoted = date(2027, 3, 31)  # after the 120 winning days; the losses follow
    state = candidates.rule_state(registration(), trades, date(2027, 7, 1), promoted)
    assert state.state == candidates.DEMOTED and state.since is not None
    assert promoted < state.since <= date(2027, 5, 29)
    kept = candidates.rule_state(registration(), trades.iloc[:120], date(2027, 7, 1), promoted)
    assert kept.state == candidates.SIGNAL


def test_forward_trades_move_the_posterior() -> None:
    gains = candidates.update(PRIOR, closed_trades([0.05] * 40, date(2026, 12, 1)), 7)
    assert gains["mean"] > PRIOR["mean"] and gains["p_hit"] > PRIOR["p_hit"]
    # A market-wide day of 100 entries is one trade day: no move of the mean yet.
    one_day = candidates.update(PRIOR, closed_trades([-0.05] * 100, date(2026, 12, 1), 100), 7)
    assert one_day["mean"] == PRIOR["mean"]
    nothing = candidates.update(PRIOR, closed_trades([], date(2026, 12, 1)), 7)
    assert nothing["mean"] == PRIOR["mean"] and nothing["p_hit"] == pytest.approx(0.55)


def test_section_quotes_history_tools_and_size(tmp_path: Path) -> None:
    entries = [{"symbol": f"S{i}USDT", "turnover_rank": i} for i in range(1, 9)]
    document = {
        "rules": [
            {"hash": RULE.hash, "status": "entries", "entries": entries, "side": "long",
             "horizon_days": 7, "p_edge": 0.99, "p_hit": 0.6, "state": "candidate"}
        ]
    }  # fmt: skip
    state = candidates.State(candidates.CANDIDATE, None, PRIOR, 0, 0, 1)
    text = candidates.section(
        date(2026, 11, 30), [registration()], document, {RULE.hash: state}, {"S1USDT": 2.0e6}
    )
    assert "CANDIDATE" in text and "fa > q90 -> LONG 7d" in text
    assert "S1USDT (#1, depth ±1 % $2.0M, <= $400k at 10 bps)" in text
    assert "S2USDT (#2, no book depth)" in text and "S4USDT" not in text
    assert "8 members: a market bet" in text and "market timing" in text
    assert "survives <= 6x" in text and "+10%" in text and "P(edge>0) >0.99" in text
    # A rule that picks coins lists six of them.
    picker = {**registration(), "history": {**HISTORY, "mean_excess": 0.03}}
    text = candidates.section(
        date(2026, 11, 30), [picker], document, {RULE.hash: state}, {"S1USDT": 2.0e6}
    )
    assert "S6USDT" in text and "+2 more" in text and "market timing" not in text
    assert "2026-11-30 01:00 UTC" in text


def test_section_quotes_the_forward_record_alone_once_it_moves() -> None:
    entries = [{"symbol": "S1USDT", "turnover_rank": 1}]
    document = {
        "rules": [
            {"hash": RULE.hash, "status": "entries", "entries": entries, "side": "long",
             "horizon_days": 7, "p_edge": 0.99, "p_hit": 0.6, "state": "candidate"}
        ]
    }  # fmt: skip
    day = date(2027, 2, 1)
    early = candidates.State(candidates.CANDIDATE, None, PRIOR, 9, 9, 64, 0.97)
    text = candidates.section(day, [registration()], document, {RULE.hash: early}, {})
    assert "forward 9 trade days closed since 2026-11-29\n" in text and "alone" not in text
    moved = candidates.State(candidates.CANDIDATE, None, PRIOR, 30, 30, 64, 0.634)
    text = candidates.section(day, [registration()], document, {RULE.hash: moved}, {})
    assert "forward 30 trade days closed since 2026-11-29, alone P 0.63\n" in text


def test_rules_on_shared_coins_are_one_bet(tmp_path: Path) -> None:
    def rule(
        name: str, side: str, symbols: list[str], picker: bool = False, horizon: int = 7
    ) -> tuple:
        definition = {**registration()["definition"], "side": side, "horizon": horizon}
        reg = {**registration(), "hash": name, "text": f"{name} > q90 -> {side} 7d",
               "definition": definition}  # fmt: skip
        if picker:
            reg["history"] = {**HISTORY, "mean_excess": 0.03}
        entries = [{"symbol": f"{s}USDT", "turnover_rank": int(s[1:])} for s in symbols]
        logged = {
            "hash": name, "status": "entries", "entries": entries, "side": side,
            "horizon_days": 7, "p_edge": 0.99, "p_hit": 0.6, "state": "candidate",
        }  # fmt: skip
        return reg, logged

    rules = [
        rule("ra", "long", ["S1", "S2", "S3"]),
        rule("rb", "short", ["S2"]),  # the other side: a bet of its own
        rule("rc", "long", ["S9", "S5"], horizon=14),  # joins ra through rd: transitive
        rule("rd", "long", ["S3", "S5", "S2"]),
        rule("re", "long", ["S7"]),  # no shared coin
    ]
    registry, document = [r[0] for r in rules], {"rules": [r[1] for r in rules]}
    state = candidates.State(candidates.CANDIDATE, None, PRIOR, 0, 0, 1)
    current = {r["hash"]: state for r in registry}
    groups = candidates.bets(document["rules"], {r["hash"]: r for r in registry})
    assert [[r["hash"] for r in g] for g in groups] == [["ra", "rc", "rd"], ["rb"], ["re"]]
    text = candidates.section(date(2026, 12, 4), registry, document, current, {})
    blocks = text.split("\n\n")
    assert len(blocks) == 4  # the head and three bets
    assert blocks[1].startswith(
        "3 rules = one bet on a market rebound: LONG, 5 coins; the most traded - "
        "S1USDT (#1, no book depth), S2USDT (#2, no book depth), S3USDT (#3, no book depth)"
    )
    assert "in all" not in blocks[1]  # no coin common to all three
    assert blocks[1].count("\n• ") == 3 and "ra > q90 · 7d · CANDIDATE: P >0.99" in blocks[1]
    assert "(<= 6x)" in blocks[1] and "; 3 coins; forward 0 t.d." in blocks[1]
    assert "  exit 2026-12-11 (7d), 2026-12-18 (14d) at 01:00 UTC\n" in blocks[1]
    assert "  size: no book depth for the 5 coins" in blocks[1]
    assert "-> SHORT 7d" in blocks[2] and "-> LONG 7d" in blocks[3]  # alone: the full block
    assert "crashed" not in text
    # Crashed coins among today's entries: one line under the head, by turnover rank; a
    # crashed coin with no entry today is not named.
    crashed = {"S5USDT": -0.9, "S2USDT": -0.975, "S8USDT": -0.95}
    text = candidates.section(date(2026, 12, 4), registry, document, current, {}, crashed)
    assert text.split("\n\n")[0].splitlines()[1] == (
        "⚠️ crashed from the 14 d high (pump-and-dump?): S2USDT -98%, S5USDT -90% - "
        "the rules are unchanged"
    )
    # Two coin pickers sharing coins: one bet, but not on the market; the common coins listed.
    pickers = [rule("pa", "long", ["S1", "S2"], True), rule("pb", "long", ["S2", "S4"], True)]
    text = candidates.section(
        date(2026, 12, 4), [r[0] for r in pickers], {"rules": [r[1] for r in pickers]},
        {"pa": state, "pb": state}, {"S1USDT": 2.0e6, "S2USDT": 1.0e6},
    )  # fmt: skip
    assert "2 rules = one bet on the same coins: LONG, 3 coins" in text
    assert "  in all 2: S2USDT\n" in text and "  exit 2026-12-11 (7d) at 01:00 UTC" in text
    # Equal weights: the thinnest book caps every share; a coin without depth is not sized.
    assert (
        "  size: <= $400k in all at equal weights over 2 coins, each <= 10 bps "
        "(thinnest S2USDT $200k); 1 without book depth, not sized"
    ) in text


def test_leverage_survives_the_mae() -> None:
    assert candidates.leverage(-0.143) == 6
    assert candidates.leverage(-0.0) == candidates.MAX_LEVERAGE
    assert candidates.leverage(-0.9) == 1


INSTRUMENT_HISTORY = {
    **HISTORY, "events": 297, "mean_net": 0.036, "median_net": 0.023, "mae_p10": -0.10,
    "mfe_median": 0.06,
}  # fmt: skip
INSTRUMENT_PRIOR = {**PRIOR, "mean": 0.02, "p_edge": 0.9772498680518209}  # mean / sd = 2


def decide(directory: Path, instrument: str, on: date) -> None:
    comparison = {name: INSTRUMENT_HISTORY for name in candidates.INSTRUMENTS}
    decision = {
        "hash": RULE.hash, "instrument": instrument, "decided_on": on.isoformat(),
        "comparison": {**comparison, candidates.RULE_COINS: HISTORY},
        "history": None if instrument == candidates.RULE_COINS else INSTRUMENT_HISTORY,
        "posterior": None if instrument == candidates.RULE_COINS else INSTRUMENT_PRIOR,
    }  # fmt: skip
    with (directory / candidates.INSTRUMENTS_FILE).open("a", encoding="utf-8") as out:
        out.write(json.dumps(decision) + "\n")


def test_the_log_offers_the_instrument_from_the_day_after_its_decision(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    decide(directory, "top10", date(2026, 11, 30))
    decide(directory, "btc", date(2026, 11, 30))  # a second decision of a rule is ignored
    quiet = date(2026, 12, 2)
    panel = features(quiet)
    panel.loc[panel["decision_date"] == pd.Timestamp(quiet), "fa"] = -5.0  # the rule is silent

    def logged(day: date) -> dict:
        result = candidates.run_day(at(day, 0), directory, panel, no_labels(), {})
        assert result.document is not None
        return result.document["rules"][0]

    first = logged(date(2026, 11, 30))  # the day of the decision: still the coins
    assert "instrument" not in first and first["entries"]
    assert first["entries"] == candidates.todays_entries(panel, [RULE], date(2026, 11, 30))[0]
    second = logged(date(2026, 12, 1))
    members = candidates.todays_entries(panel, [RULE], date(2026, 12, 1))[0]
    assert second["instrument"] == "top10" and second["members"] == len(members) > 0
    assert [e["turnover_rank"] for e in second["entries"]] == list(range(1, 11))
    assert second["status"] == candidates.ENTRIES
    assert second["p_edge"] == pytest.approx(INSTRUMENT_PRIOR["p_edge"])  # gate 6: the instrument
    third = logged(quiet)  # no member meets the rule: no instrument entry either
    assert third["status"] == candidates.NO_ENTRIES and third["entries"] == []
    assert third["instrument"] == "top10" and third["members"] == 0
    status = json.loads((directory / "status.json").read_text())
    assert status["rules"][0]["instrument"] == "top10"
    assert status["rules"][0]["history_mean_net"] == INSTRUMENT_HISTORY["mean_net"]


def test_a_rule_that_keeps_its_coins_is_followed_as_registered(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    decide(directory, candidates.RULE_COINS, date(2026, 11, 29))
    day = date(2026, 11, 30)
    panel = features(day)
    result = candidates.run_day(at(day, 0), directory, panel, no_labels(), {})
    assert result.document is not None
    (rule,) = result.document["rules"]
    assert "instrument" not in rule and rule["p_edge"] == PRIOR["p_edge"]
    assert rule["entries"] == candidates.todays_entries(panel, [RULE], day)[0]
    (effective,) = candidates.effective_registry(directory)
    assert effective["posterior"] == PRIOR and effective["alternatives"]["btc"]["mean_net"] == 0.036


def test_section_shows_the_instrument_instead_of_the_coins(tmp_path: Path) -> None:
    directory = registered(tmp_path)
    decide(directory, "btc", date(2026, 11, 29))
    (effective,) = candidates.effective_registry(directory)
    entry = {"symbol": "BTCUSDT", "turnover_rank": 1}
    document = {
        "rules": [
            {"hash": RULE.hash, "status": "entries", "entries": [entry], "side": "long",
             "horizon_days": 7, "p_edge": 0.97, "p_hit": 0.6, "state": "candidate",
             "instrument": "btc", "members": 47}
        ]
    }  # fmt: skip
    state = candidates.State(candidates.CANDIDATE, None, INSTRUMENT_PRIOR, 0, 0, 1)
    text = candidates.section(
        date(2026, 11, 30), [effective], document, {RULE.hash: state}, {"BTCUSDT": 1.0e8}
    )
    assert "trade BTCUSDT: BTCUSDT (#1, depth ±1 % $100.0M, <= $20.0M at 10 bps)" in text
    assert "instead of the 47 members meeting the rule" in text
    assert "MAE p10 -14%" in text  # the coins', for comparison
    assert "survives <= 9x" in text and "history 297 trade days: median +2.3%" in text
    # Kept coins: the alternatives on the same days follow the members.
    keep = registered(tmp_path / "keep")
    decide(keep, candidates.RULE_COINS, date(2026, 11, 29))
    (kept,) = candidates.effective_registry(keep)
    document["rules"][0] = {
        **document["rules"][0], "instrument": None,
        "entries": [{"symbol": f"S{i}USDT", "turnover_rank": i} for i in range(1, 9)],
    }  # fmt: skip
    text = candidates.section(date(2026, 11, 30), [kept], document, {RULE.hash: state}, {})
    assert "8 members: a market bet" in text
    assert "on its days, per day: coins +5.9% (MAE p10 -14%), BTC +3.6% (MAE p10 -10%)" in text
    assert "top-10 +3.6%" in text and "coins kept" in text
