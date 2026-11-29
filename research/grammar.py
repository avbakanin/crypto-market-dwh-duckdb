"""The rule grammar of the hypothesis engine (docs/hypothesis_engine.md), fixed and versioned.

A rule: a condition on one or two features of (decision day, contract), a side and a
horizon. A condition compares a feature with a quantile of that feature's own history:
the pooled values of every member on every decision day before the first day of the
month (point in time: no value of the month itself or later counts). Single conditions use
the tails q10 / q20 (below) and q80 / q90 (above); pairs combine the q20 / q80 tails of two
features. Neighbouring levels (q05, q30, q70, q95) only serve the robustness gate.

A rule is identified by the hash of its definition. A new grammar version may add
features or levels; the rules it shares with an older version keep their hash and are not
counted or scored again (research/engine.py, the hypothesis ledger).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from itertools import combinations

import numpy as np
import pandas as pd

GRAMMAR_VERSION = 1
THRESHOLD_METHOD = "pooled_history_before_month_v1"  # part of every rule's hash

SIDES = ("long", "short")
HORIZONS = (1, 3, 7, 14)
SINGLE_LEVELS = (0.10, 0.20, 0.80, 0.90)
PAIR_LEVELS = (0.20, 0.80)
LEVEL_GRID = (0.05, 0.10, 0.20, 0.30, 0.70, 0.80, 0.90, 0.95)  # low tail | high tail
MIN_HISTORY_DAYS = 60  # decision days with a value before a threshold is defined

# docs/features_and_labels.md: int_um__features_daily (days <= D-1) and
# int_um__structure_features_daily (premium D-1, spot and depth D-2); market features are
# the same for every member of the day.
FEATURES = (
    # price, trend, volatility, volume
    "ret_1d", "ret_7d", "ret_30d", "close_to_sma20", "close_to_sma50", "rv_7d", "rv_30d",
    "turnover_z_30d", "taker_buy_share_7d", "rel_btc_ret_7d", "rel_btc_ret_30d",
    "beta_btc_30d",
    # derivatives positioning
    "funding_7d", "funding_z_30d", "oi_chg_1d", "oi_chg_7d", "global_ls_chg_7d",
    "top_position_ls",
    # market structure
    "premium_1d", "premium_z_30d", "spot_share_7d", "spot_share_chg_30d",
    "spot_taker_buy_share_7d", "depth_1pct_to_turnover_7d", "depth_chg_7d",
    "imbalance_1pct_7d",
    # market regime
    "btc_close_to_sma50", "btc_ret_7d", "btc_ret_30d", "breadth_above_sma20",
    "market_funding_1d",
)  # fmt: skip


@dataclass(frozen=True, order=True)
class Condition:
    feature: str
    q: float  # below the q quantile when q < 0.5, above it otherwise

    @property
    def below(self) -> bool:
        return self.q < 0.5

    @property
    def text(self) -> str:
        return f"{self.feature} {'<' if self.below else '>'} q{round(self.q * 100):02d}"


@dataclass(frozen=True)
class Rule:
    conditions: tuple[Condition, ...]
    side: str
    horizon: int

    def definition(self) -> dict:
        return {
            "conditions": [[c.feature, c.q] for c in self.conditions],
            "side": self.side,
            "horizon": self.horizon,
            "thresholds": THRESHOLD_METHOD,
        }

    @property
    def hash(self) -> str:
        canonical = json.dumps(self.definition(), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    @property
    def name(self) -> str:
        """The rule's name in the hypothesis ledger."""
        return f"rule:{self.hash}"

    @property
    def text(self) -> str:
        return f"{' and '.join(c.text for c in self.conditions)} -> {self.side} {self.horizon}d"

    @classmethod
    def from_definition(cls, definition: dict) -> Rule:
        conditions = tuple(Condition(f, float(q)) for f, q in definition["conditions"])
        return cls(conditions, definition["side"], int(definition["horizon"]))


def condition_sets(features: tuple[str, ...] = FEATURES) -> list[tuple[Condition, ...]]:
    """Every condition of the grammar: single features, then pairs of distinct features."""
    singles = [(Condition(f, q),) for f in features for q in SINGLE_LEVELS]
    pairs = [
        (Condition(a, qa), Condition(b, qb))
        for a, b in combinations(features, 2)
        for qa in PAIR_LEVELS
        for qb in PAIR_LEVELS
    ]
    return singles + pairs


def rules(
    features: tuple[str, ...] = FEATURES,
    sides: tuple[str, ...] = SIDES,
    horizons: tuple[int, ...] = HORIZONS,
) -> list[Rule]:
    return [
        Rule(conditions, side, h)
        for conditions in condition_sets(features)
        for side in sides
        for h in horizons
    ]


def neighbours(conditions: tuple[Condition, ...]) -> list[tuple[Condition, ...]]:
    """The condition with one leg moved to an adjacent level of its tail (the robustness
    gate's plateau check)."""
    low, high = LEVEL_GRID[:4], LEVEL_GRID[4:]
    out = []
    for i, c in enumerate(conditions):
        tail = low if c.below else high
        k = tail.index(c.q)
        for j in (k - 1, k + 1):
            if 0 <= j < len(tail):
                moved = Condition(c.feature, tail[j])
                out.append(conditions[:i] + (moved,) + conditions[i + 1 :])
    return out


def mask(
    th: Thresholds,
    month_index: np.ndarray,
    x: Callable[[str], np.ndarray],
    conditions: tuple[Condition, ...],
) -> np.ndarray:
    """Rows meeting every condition (a missing value or threshold meets none). `x` gives a
    feature's values for the rows; month_index points each row to its month's thresholds."""
    hit = np.ones(len(month_index), dtype=bool)
    for c in conditions:
        threshold = th.values[(c.feature, c.q)][month_index]
        values = x(c.feature)
        hit &= (values < threshold) if c.below else (values > threshold)
    return hit


def month_number(dates: pd.Series) -> np.ndarray:
    values = pd.to_datetime(dates)
    return (values.dt.year * 12 + values.dt.month - 1).to_numpy()


@dataclass
class Thresholds:
    """Quantile thresholds per (feature, level) for every month of a panel."""

    months: np.ndarray  # sorted month numbers (year * 12 + month - 1)
    values: dict[tuple[str, float], np.ndarray]  # one threshold per month, NaN if undefined

    def month_index(self, dates: pd.Series) -> np.ndarray:
        rows = month_number(dates)
        index = np.searchsorted(self.months, rows)
        if (index >= len(self.months)).any() or (self.months[index] != rows).any():
            raise ValueError("a row's month has no thresholds")
        return index


def thresholds(
    panel: pd.DataFrame,
    features: tuple[str, ...] = FEATURES,
    levels: tuple[float, ...] = LEVEL_GRID,
    min_days: int = MIN_HISTORY_DAYS,
) -> Thresholds:
    """Point-in-time thresholds: for each month, the quantiles of every value of the feature
    decided before the month began. `panel` is sorted by decision_date."""
    dates = pd.to_datetime(panel["decision_date"])
    if not dates.is_monotonic_increasing:
        raise ValueError("panel must be sorted by decision_date")
    month = month_number(dates)
    months, first_row = np.unique(month, return_index=True)
    day = dates.to_numpy().astype("datetime64[D]").astype(np.int64)
    values: dict[tuple[str, float], np.ndarray] = {}
    for feature in features:
        x = panel[feature].to_numpy(dtype=float)
        valid = ~np.isnan(x)
        # Distinct days with a value, counted up to (not including) each month's first row.
        rows = np.flatnonzero(valid)
        seen = np.zeros(len(x), dtype=bool)
        seen[rows[np.r_[True, day[rows][1:] != day[rows][:-1]]] if len(rows) else rows] = True
        days_before = np.r_[0, np.cumsum(seen)][first_row]
        table = np.full((len(months), len(levels)), np.nan)
        for m, (start, n_days) in enumerate(zip(first_row, days_before, strict=True)):
            if n_days >= min_days:
                history = x[:start]
                table[m] = np.quantile(history[~np.isnan(history)], levels)
        for k, level in enumerate(levels):
            values[(feature, level)] = table[:, k]
    return Thresholds(months, values)
