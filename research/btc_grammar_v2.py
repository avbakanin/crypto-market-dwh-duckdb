"""Grammar btc_v2 of the BTC track (docs/btc_track.md, "Grammar btc_v2"): a focused list of
daily rules, each with its logic in one line, from the on-chain reconnaissance on the
discovery period only (B4b) and the owner's candidates of 2026-12-05. The candidates and
their power before the run are in research/btc_power.py; only the candidates that pass the
power criterion are registered (REGISTERED), the rest are listed with the reason they were
dropped. Fixed once committed: a new idea is a new grammar version, never an edit here.

A leg is either a quantile of a feature over the discovery decisions (as btc_v1, the same
threshold method) or a flag with a fixed, economically defined threshold (FLAGS): the
perpetual's features have only 2020-2021 in discovery, a bull market, so their quantiles go
stale (source note 163); a sign or the funding baseline does not.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import pandas as pd

from research.btc_grammar import BtcRule
from research.grammar import Condition

GRAMMAR = "btc_v2"
THRESHOLD_METHOD = "discovery_quantiles_v1"  # quantile legs as btc_v1; flags are fixed
CADENCE = "1d"
FUNDING_BASELINE_7D = 0.0001 * 3 * 7  # Binance's interest component, 0.01 % per 8 hours


def _x(p: pd.DataFrame, name: str) -> np.ndarray:
    return p[name].to_numpy(dtype=float)


def _downtrend(p: pd.DataFrame) -> np.ndarray:
    return (_x(p, "sma50_to_sma200") < 0) & (_x(p, "close_to_sma200") < 0)


# Flag -> (its text, its column from a daily panel). NaN inputs give False: a flag of the
# perpetual's features never fires before 2020.
FLAGS: dict[str, tuple[str, Callable[[pd.DataFrame], np.ndarray]]] = {
    "downtrend": ("downtrend (sma50 < sma200, close < sma200)", _downtrend),
    "below_realized": ("price below realized price (mvrv < 1)", lambda p: _x(p, "mvrv") < 1),
    "funding_hot": (
        "funding 7d above the baseline",
        lambda p: _x(p, "funding_7d") > FUNDING_BASELINE_7D,
    ),
    "funding_negative": ("funding 7d < 0", lambda p: _x(p, "funding_7d") < 0),
    "premium_positive": ("premium 7d > 0", lambda p: _x(p, "premium_7d") > 0),
}
# Daily features the flags read.
FLAG_INPUTS = ("sma50_to_sma200", "close_to_sma200", "mvrv", "funding_7d", "premium_7d")


@dataclass(frozen=True)
class Flag(Condition):
    """A fixed condition: met where the flag's column is > 0 (research.grammar.mask treats
    an is_filter condition so, and the robustness gate has no neighbour for it)."""

    q: float = 1.0

    @property
    def is_filter(self) -> bool:
        return True

    @property
    def text(self) -> str:
        return FLAGS[self.feature][0]


def leg(feature: str, q: float | None = None) -> Condition:
    return Flag(feature) if q is None else Condition(feature, q)


def add_flags(panel: pd.DataFrame) -> pd.DataFrame:
    """The panel with one 0/1 column per flag."""
    out = panel.copy()
    for name, (_, column) in FLAGS.items():
        out[name] = column(out).astype(float)
    return out


@dataclass(frozen=True)
class BtcRuleV2(BtcRule):
    def definition(self) -> dict:
        return {
            "grammar": GRAMMAR,
            "cadence": self.cadence,
            "conditions": [[c.feature, c.q] for c in self.conditions],
            "side": self.side,
            "horizon": self.horizon,
            "thresholds": THRESHOLD_METHOD,
        }

    @property
    def text(self) -> str:
        legs = " and ".join(c.text for c in self.conditions)
        return f"BTC {self.cadence} v2: {legs} -> {self.side} {self.horizon}d"

    @classmethod
    def from_definition(cls, definition: dict) -> BtcRuleV2:
        conditions = tuple(
            Flag(f) if f in FLAGS else Condition(f, float(q)) for f, q in definition["conditions"]
        )
        return cls(conditions, definition["side"], int(definition["horizon"]), CADENCE)


def rule_from_definition(definition: dict) -> BtcRule:
    """A btc_v1 or btc_v2 rule from its stored definition."""
    if definition.get("grammar") == GRAMMAR:
        return BtcRuleV2.from_definition(definition)
    return BtcRule.from_definition(definition)


@dataclass(frozen=True)
class Candidate:
    rule: BtcRuleV2
    logic: str  # one line: why it should work
    group: str


def _c(group: str, legs: tuple[Condition, ...], side: str, h: int, logic: str) -> Candidate:
    return Candidate(BtcRuleV2(legs, side, h, CADENCE), logic, group)


DOWN = leg("downtrend")

# Every candidate considered before the run, in the order of docs/btc_track.md (a table:
# one line per candidate).
# ruff: noqa: E501
CANDIDATES: tuple[Candidate, ...] = (
    # On-chain valuation (full discovery, 2016-2021).
    _c("valuation", (leg("mvrv", 0.10),), "long", 14, "deep under realized cost: holders capitulated, sellers exhausted"),
    _c("valuation", (leg("mvrv", 0.10),), "long", 7, "the same, shorter hold"),
    _c("valuation", (leg("mvrv", 0.20),), "long", 14, "the same at a looser level"),
    _c("valuation", (leg("below_realized"),), "long", 14, "price below the average coin's cost basis: historic accumulation zone"),
    _c("valuation", (leg("mvrv", 0.90),), "short", 14, "far above cost basis: profit-taking supply overhangs"),
    _c("valuation", (leg("mvrv", 0.90),), "short", 7, "the same, shorter hold"),
    _c("valuation", (leg("drawdown_365d", 0.10), leg("mvrv", 0.20)), "long", 14, "deep drawdown at low valuation: value, not a falling knife"),
    # Exchange flows (full discovery; revised history, source note 164).
    _c("flows", (leg("exch_netflow_7d", 0.20),), "long", 7, "coins leaving exchanges: less supply for sale"),
    _c("flows", (leg("exch_netflow_7d", 0.20),), "long", 14, "the same, longer hold"),
    _c("flows", (leg("exch_netflow_30d", 0.20),), "long", 14, "a month of outflows: sustained accumulation"),
    _c("flows", (leg("exch_supply_chg_30d", 0.20),), "long", 14, "exchange balances falling: supply squeeze"),
    _c("flows", (DOWN, leg("exch_netflow_7d", 0.80)), "short", 7, "coins sent to exchanges in a downtrend: holders preparing to sell"),
    _c("flows", (DOWN, leg("exch_netflow_7d", 0.80)), "short", 14, "the same, longer hold"),
    _c("flows", (DOWN, leg("exch_supply_chg_30d", 0.80)), "short", 14, "exchange balances rising in a downtrend: supply overhang"),
    # Downtrend short with overheated longs (perpetual era).
    _c("trend_short", (DOWN,), "short", 7, "below a falling SMA200: the trend continues"),
    _c("trend_short", (DOWN,), "short", 14, "the same, longer hold"),
    _c("trend_short", (DOWN, leg("funding_hot")), "short", 3, "longs pay above baseline against the trend: crowded, fuel for a flush"),
    _c("trend_short", (DOWN, leg("funding_hot")), "short", 7, "the same, longer hold"),
    _c("trend_short", (DOWN, leg("funding_z_30d", 0.80)), "short", 7, "funding spiking against the trend: late longs"),
    _c("trend_short", (DOWN, leg("oi_chg_7d", 0.80)), "short", 3, "leverage built into a downtrend: liquidation fuel"),
    _c("trend_short", (DOWN, leg("oi_chg_7d", 0.80)), "short", 7, "the same, longer hold"),
    _c("trend_short", (DOWN, leg("premium_positive")), "short", 7, "perp above spot in a downtrend: longs chase a bounce"),
    # Capitulation (perpetual era).
    _c("capitulation", (leg("ret_7d", 0.10), leg("oi_chg_7d", 0.20), leg("funding_negative")), "long", 7, "crash with leverage flushed and shorts paying: forced selling is done"),
    _c("capitulation", (leg("ret_7d", 0.10), leg("oi_chg_7d", 0.20), leg("funding_negative")), "long", 14, "the same, longer hold"),
    _c("capitulation", (leg("ret_7d", 0.10), leg("funding_negative")), "long", 7, "crash with shorts paying: crowded short side, squeeze risk"),
    _c("capitulation", (leg("ret_7d", 0.10), leg("oi_chg_7d", 0.20)), "long", 7, "crash with open interest cut: liquidations cleared"),
)  # fmt: skip

# The candidates that passed the power criterion (research/btc_power.py), registered and
# run; set in the pre-registration commit from the power table, never after the run.
REGISTERED: tuple[str, ...] = ()


def candidate_rules() -> list[BtcRuleV2]:
    return [c.rule for c in CANDIDATES]


def rules() -> list[BtcRuleV2]:
    """The registered rules of btc_v2."""
    by_hash = {c.rule.hash: c.rule for c in CANDIDATES}
    return [by_hash[h] for h in REGISTERED]


def features() -> tuple[str, ...]:
    """Every daily feature a candidate reads (flags as their inputs)."""
    names: list[str] = []
    for c in CANDIDATES:
        for cond in c.rule.conditions:
            names += list(FLAG_INPUTS) if isinstance(cond, Flag) else [cond.feature]
    return tuple(dict.fromkeys(names))


def flag_mask(panel: pd.DataFrame, name: str) -> np.ndarray:
    return FLAGS[name][1](panel)
