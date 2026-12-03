"""Instruments for market-timing candidates: the same days in BTC, ETH or the top 10 instead
of the rule's coins; the instrument is chosen only when it earns at least 0.8 x the coins
and is safer or deeper; a rule is decided once, and every comparison enters the ledger."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from research import engine, instruments, ledger
from research.grammar import Condition, Rule
from signals import candidates

RULE = Rule((Condition("mkt", 0.8),), "long", 7)
OTHER = Rule((Condition("mkt", 0.9),), "long", 7)  # a second member of the gate-3 family
FAST = engine.Settings(samples=500)
SYMBOLS = ["BTCUSDT", "ETHUSDT", *[f"S{i:02d}USDT" for i in range(3, 21)]]
Q80 = 0.8416212335729143  # of the standard normal


def panel(seed: int = 0, btc: float = 1.0, btc_extra: float = 0.0) -> pd.DataFrame:
    """mkt: one value per day. Above its q80 (the rule fires on every member) the market
    gains 3 % in 7 days; BTC gains `btc` x that (+ `btc_extra`). Alts are noisier, fall
    deeper (MAE) and have thin books; books exist from 2023."""
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2019-10-01", "2025-08-31", freq="D")
    n_days, n_sym = len(dates), len(SYMBOLS)
    out = pd.DataFrame(
        {
            "decision_date": np.repeat(dates, n_sym),
            "symbol": np.tile(SYMBOLS, n_days),
            "turnover_rank": np.tile(np.arange(1, n_sym + 1), n_days),
        }
    )
    mkt = rng.normal(size=n_days)
    out["mkt"] = np.repeat(mkt, n_sym)
    out["btc_close_to_sma50"] = np.repeat(rng.normal(size=n_days), n_sym)
    market = np.repeat(0.03 * (mkt > Q80) + rng.normal(0, 0.005, n_days), n_sym)
    is_btc = out["symbol"].to_numpy() == "BTCUSDT"
    major = is_btc | (out["symbol"].to_numpy() == "ETHUSDT")
    gross = np.where(is_btc, btc * market + btc_extra, market)
    gross = gross + rng.normal(size=len(out)) * np.where(major, 0.01, 0.06)
    cost = 0.002
    out["nl_7"], out["ns_7"] = gross - cost, -gross - cost
    fall = np.where(major, 0.02, 0.15)
    out["mael_7"] = np.minimum(out["nl_7"], 0) - fall
    out["maes_7"] = np.minimum(out["ns_7"], 0) - fall
    out["mfel_7"] = np.maximum(out["nl_7"], 0) + 0.02
    out["mfes_7"] = np.maximum(out["ns_7"], 0) + 0.02
    out["cost_7"] = cost
    depth = np.where(is_btc, 1e8, np.where(major, 5e7, 2e5))
    out["depth_side_1pct"] = np.where(out["decision_date"] >= "2023-01-01", depth, np.nan)
    return out


def full_frame(p: pd.DataFrame) -> engine.Frame:
    return engine.frames(p, [RULE], FAST)[2]


def decided(p: pd.DataFrame) -> tuple[str, dict]:
    frame = full_frame(p)
    return instruments.compare(frame, RULE, engine.Bootstrap(frame.n_days, FAST.samples, 0))


def test_instruments_are_taken_on_the_rule_days_only() -> None:
    frame = full_frame(panel())
    coins = instruments.positions(frame, RULE, candidates.RULE_COINS)
    days = np.unique(frame.day[coins])
    symbols = frame.panel["symbol"].to_numpy()
    for name, expected in (("btc", {"BTCUSDT"}), ("eth", {"ETHUSDT"})):
        rows = instruments.positions(frame, RULE, name)
        assert set(symbols[rows]) == expected
        assert np.array_equal(np.unique(frame.day[rows]), days)
    top = instruments.positions(frame, RULE, "top10")
    assert set(frame.x("turnover_rank")[top]) == set(range(1, 11))
    assert top.sum() == 10 * len(days)


def fake_frame(day: list[int], net: list[float], depth: list[float]) -> SimpleNamespace:
    arrays = {"depth_side_1pct": np.array(depth)}
    n = np.array(net)
    return SimpleNamespace(
        day=np.array(day),
        n_days=4,
        net={("long", 7): n},
        mae={("long", 7): n - 0.1},
        mfe={("long", 7): n + 0.1},
        x=arrays.__getitem__,
        base=lambda column: np.zeros(len(day)),
    )


def test_profile_weighs_days_equally_and_sizes_by_the_thinnest_leg() -> None:
    # Day 0: three legs of +3 %, one with no book; day 2: one leg of -1 %.
    frame = fake_frame([0, 0, 0, 2], [0.03, 0.03, 0.03, -0.01], [1e6, 2e6, np.nan, 5e5])
    row = instruments.profile(frame, np.ones(4, dtype=bool), ("long", 7))  # type: ignore[arg-type]
    assert row["days"] == 2 and row["events"] == 4
    assert row["mean_net"] == pytest.approx(0.01)  # per day, not per position (0.02)
    assert row["hit_rate"] == pytest.approx(0.5)
    # Only day 2 has a book for every leg: 1 leg x $500k x 10 / 50 bps.
    assert row["book_days"] == 1 and row["size_median"] == pytest.approx(1e5)
    booked = fake_frame([0, 0, 0, 2], [0.03, 0.03, 0.03, -0.01], [1e6, 2e6, 4e6, 5e5])
    row = instruments.profile(booked, np.ones(4, dtype=bool), ("long", 7))  # type: ignore[arg-type]
    assert row["size_median"] == pytest.approx((3 * 1e6 * 0.2 + 1e5) / 2)


def test_an_instrument_as_good_and_safer_is_traded() -> None:
    choice, table = decided(panel(btc_extra=0.005))
    assert table["btc"]["not_worse"] and table["btc"]["safer"] and table["btc"]["deeper"]
    assert table["eth"]["qualifies"]  # as good, safer: BTC earns more
    assert not table["top10"]["deeper"]  # ten legs, eight of them thin alts
    assert choice == "btc"  # the qualifier that earns most


def test_an_instrument_that_earns_less_is_not_traded_however_safe() -> None:
    choice, table = decided(panel(btc=0.5))
    assert table["btc"]["safer"] and table["btc"]["deeper"]
    assert not table["btc"]["not_worse"]
    assert table["eth"]["qualifies"]  # ETH still earns the market
    assert choice == "eth"


def test_not_worse_means_at_least_0_8_of_the_coins() -> None:
    _, near = decided(panel(btc=0.9))
    assert near["btc"]["not_worse"]  # 0.9 x the market: within the margin
    _, far = decided(panel(btc=0.7))
    assert not far["btc"]["not_worse"]  # 0.7 x: beyond it
    assert far["btc"]["mean_diff"] < 0 and near["btc"]["mean_diff"] < 0


def test_without_a_qualifying_instrument_the_coins_stay() -> None:
    p = panel()
    is_major = p["symbol"].isin(["BTCUSDT", "ETHUSDT"]).to_numpy()
    for column in ("nl_7", "mael_7"):
        p.loc[is_major, column] = p.loc[is_major, column] - 0.03  # majors lose the move
    choice, table = decided(p)
    assert choice == candidates.RULE_COINS
    assert not any(table[n]["qualifies"] for n in candidates.INSTRUMENTS)


def registry_dir(tmp_path: Path, rule: Rule = RULE) -> Path:
    survivor = {
        "hash": rule.hash, "text": rule.text, "definition": rule.definition(),
        "full_period": {}, "posterior": {"mean": 0.03},
    }  # fmt: skip
    directory = tmp_path / "candidates"
    candidates.register([survivor], "run0", date(2026, 11, 29), directory / "registry.jsonl")
    return directory


def results(*rules: Rule) -> dict[str, dict]:
    """Engine records that reached gate 3."""
    return {r.hash: {"hash": r.hash, "definition": r.definition(), "val_p": 0.01} for r in rules}


def test_a_rule_is_decided_once_with_its_posterior_and_three_ledger_entries(
    tmp_path: Path,
) -> None:
    directory, ledger_path = registry_dir(tmp_path), tmp_path / "ledger.jsonl"
    p = panel(btc_extra=0.005)
    family = results(RULE, OTHER)
    new = instruments.run(p, directory, family, date(2026, 12, 3), "r1", ledger_path, FAST)
    assert [d["instrument"] for d in new] == ["btc"]
    decision = new[0]
    assert decision["history"] == decision["comparison"]["btc"]
    assert decision["family_prior"]["rules"] == 2
    assert 0 < decision["posterior"]["p_edge"] <= 1 and decision["validation"]["val_events"] > 0
    assert decision["protocol"]["margin"] == instruments.MARGIN
    assert instruments.run(p, directory, family, date(2026, 12, 10), "r2", ledger_path, FAST) == []
    lines = (directory / candidates.INSTRUMENTS_FILE).read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1 and json.loads(lines[0])["decided_on"] == "2026-12-03"
    names = [e["name"] for e in ledger.read(ledger_path)]
    assert sorted(names) == sorted(f"instrument:{RULE.hash}:{n}" for n in candidates.INSTRUMENTS)
    assert {e["kind"] for e in ledger.read(ledger_path)} == {"instrument"}


def test_as_good_but_neither_safer_nor_deeper_keeps_the_coins() -> None:
    p = panel()
    is_major = p["symbol"].isin(["BTCUSDT", "ETHUSDT"]).to_numpy()
    p.loc[is_major, "mael_7"] = p.loc[is_major, "mael_7"] - 0.5  # they fall deepest
    p.loc[is_major, "depth_side_1pct"] = p.loc[is_major, "depth_side_1pct"] / 1e6  # no book
    choice, table = decided(p)
    assert table["btc"]["not_worse"] and table["eth"]["not_worse"]
    assert not (table["btc"]["safer"] or table["btc"]["deeper"])
    assert choice == candidates.RULE_COINS
