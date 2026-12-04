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

Grammar v2 (2026-12-03) adds, every rule within the core universe (a filter, not a
quantile: turnover rank <= 50 and >= 180 days of history):
- classic factors as features: the day's cross-sectional ranks of the 7-day return
  (reversal), the 60-day return (momentum), 30-day volatility (low volatility), 7-day
  funding and premium (carry), the BTC beta (betting against beta), and the coin's own
  60-day return (time-series momentum);
- the market regime from public sources (int_market__regime_daily): BTC DVOL and its
  7-day change, the stablecoin supply's 30-day change, VIX and its 7-day change, the
  S&P 500's 30-day return, the 10Y yield's 30-day change, BTC realized volatility;
- hedged sides: the trade plus the opposite BTCUSDT trade of beta_btc_30d (clipped to
  [0, 3]; the forward test's hedge), which earn what the coin does beyond BTC: a short
  that works in a rising market.
Rules: the new features alone, factor x regime pairs (both on every side), and the new
regime x the v1 contract features (long and short).

Grammar v3 (2026-12-03, pre-registered in docs/hypothesis_engine.md before its run): one
market regime of alts against BTC, `alts_beat_btc_60d`, the share of the day's core
members (BTCUSDT excluded, >= 20 with a value) whose 60-day return beats BTC's. It lets a
short of alts be judged inside the regime it needs, which both fixed periods contain
(2022-2023 in discovery, 2023-2025 in validation), instead of across the 2021 alt season.
Rules, symmetric (both tails, every side): the regime alone and the regime x the v1
contract features and the factors, all within the core universe. A rule with this regime
also needs >= 60 decision days of its regime leg in each period (research/engine.py).

Grammar v4 (2026-12-04, pre-registered in docs/hypothesis_engine.md before its run): one
short mechanism with its own forward clock, built differently from the v1-v3 tails, on
the short and hedged short sides only, no core filter (pumps happen outside the top 50):
- rare extremes: a 7-day pump beyond q99 or q99.5 of its pooled history (q99.5 is about
  +100 %), with neighbours on the extreme grid q98 / q99 / q99.5 / q99.9;
- a sequence of states, three legs: a pump (7-day return above q90 / q95), a reversal
  that has begun (1-day return below q20 / q10) and funding still overheated (the last
  day's funding above q80 / q90).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from itertools import combinations

import numpy as np
import pandas as pd

GRAMMAR_VERSION = 4
THRESHOLD_METHOD = "pooled_history_before_month_v1"  # part of every rule's hash

SIDES = ("long", "short")
HEDGED_SIDES = ("long_hedged", "short_hedged")  # v2
ALL_SIDES = SIDES + HEDGED_SIDES
SHORT_SIDES = ("short", "short_hedged")  # v4
HORIZONS = (1, 3, 7, 14)
SINGLE_LEVELS = (0.10, 0.20, 0.80, 0.90)
PAIR_LEVELS = (0.20, 0.80)
LEVEL_GRID = (0.05, 0.10, 0.20, 0.30, 0.70, 0.80, 0.90, 0.95)  # low tail | high tail
EXTREME_GRID = (0.98, 0.99, 0.995, 0.999)  # v4: the far high tail, its own neighbours
THRESHOLD_LEVELS = LEVEL_GRID + EXTREME_GRID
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

# Grammar v2.
CORE = "core"  # a filter: 1.0 for members with turnover rank <= 50 and >= 180 days of history
FILTERS = {CORE: "core universe"}
CORE_MAX_RANK = 50
CORE_MIN_HISTORY_DAYS = 180
REGIME_V1 = (
    "btc_close_to_sma50", "btc_ret_7d", "btc_ret_30d", "breadth_above_sma20",
    "market_funding_1d",
)  # fmt: skip
CONTRACT_V1 = tuple(f for f in FEATURES if f not in REGIME_V1)
FACTORS = (
    "rank_ret_7d", "rank_ret_60d", "rank_rv_30d", "rank_funding_7d", "rank_premium_7d",
    "rank_beta_btc_30d", "ret_60d",
)  # fmt: skip
REGIME_V2 = (
    "dvol_btc", "dvol_btc_chg_7d", "stablecoins_chg_30d", "vix", "vix_chg_7d",
    "spx_ret_30d", "dgs10_chg_30d", "btc_rv_30d",
)  # fmt: skip
# Grammar v3: alts against BTC (research.engine.grammar_features). Rules on it need
# enough regime days in each period (Settings.min_regime_days).
REGIME_V3 = ("alts_beat_btc_60d",)
BREADTH_MIN_MEMBERS = 20  # core members with a 60-day return, BTC excluded
# Grammar v4: shorts of pumps (docs/hypothesis_engine.md, "Grammar v4").
PUMP = "ret_7d"
REVERSAL = "ret_1d"
HEAT = "funding_1d"  # the last day's funding (D-1), not in v1-v3
EXTREME_LEVELS = (0.99, 0.995)
SEQUENCE_LEVELS = {PUMP: (0.90, 0.95), REVERSAL: (0.20, 0.10), HEAT: (0.80, 0.90)}
# Per side: the label columns <name>_<h> of its net, MAE, MFE and round-trip cost
# (research/engine.py reads them; hedged ones per unit of the coin's notional).
SIDE_LABELS = {
    "long": ("nl", "mael", "mfel", "cost"),
    "short": ("ns", "maes", "mfes", "cost"),
    "long_hedged": ("nlh", "maelh", "mfelh", "costh"),
    "short_hedged": ("nsh", "maesh", "mfesh", "costh"),
}
HEDGE_SYMBOL = "BTCUSDT"
HEDGE_MAX_BETA = 3.0


@dataclass(frozen=True, order=True)
class Condition:
    feature: str
    q: float  # below the q quantile when q < 0.5, above it otherwise

    @property
    def below(self) -> bool:
        return self.q < 0.5

    @property
    def is_filter(self) -> bool:
        return self.feature in FILTERS

    @property
    def text(self) -> str:
        if self.is_filter:
            return FILTERS[self.feature]
        percent = round(self.q * 100, 1)
        level = f"{percent:02.0f}" if percent == int(percent) else f"{percent:g}"
        return f"{self.feature} {'<' if self.below else '>'} q{level}"


CORE_FILTER = Condition(CORE, 1.0)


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
    def hedged(self) -> bool:
        return self.side in HEDGED_SIDES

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


def condition_sets_v2() -> list[tuple[tuple[Condition, ...], tuple[str, ...]]]:
    """Grammar v2's condition sets, each with the sides it is tested on; every set ends with
    the core filter."""
    out: list[tuple[tuple[Condition, ...], tuple[str, ...]]] = []
    for f in FACTORS + REGIME_V2:
        out += [((Condition(f, q), CORE_FILTER), ALL_SIDES) for q in SINGLE_LEVELS]
    for groups, sides in (
        ((FACTORS, REGIME_V1 + REGIME_V2), ALL_SIDES),
        ((REGIME_V2, CONTRACT_V1), SIDES),
    ):
        for a in groups[0]:
            for b in groups[1]:
                out += [
                    ((Condition(a, qa), Condition(b, qb), CORE_FILTER), sides)
                    for qa in PAIR_LEVELS
                    for qb in PAIR_LEVELS
                ]
    return out


def rules_v2(horizons: tuple[int, ...] = HORIZONS) -> list[Rule]:
    return [
        Rule(conditions, side, h)
        for conditions, sides in condition_sets_v2()
        for side in sides
        for h in horizons
    ]


def condition_sets_v3() -> list[tuple[Condition, ...]]:
    """Grammar v3's condition sets (every side): the alts-vs-BTC regime alone and paired
    with each v1 contract feature and factor; each set ends with the core filter."""
    out = [(Condition(r, q), CORE_FILTER) for r in REGIME_V3 for q in SINGLE_LEVELS]
    out += [
        (Condition(r, qa), Condition(b, qb), CORE_FILTER)
        for r in REGIME_V3
        for b in CONTRACT_V1 + FACTORS
        for qa in PAIR_LEVELS
        for qb in PAIR_LEVELS
    ]
    return out


def rules_v3(horizons: tuple[int, ...] = HORIZONS) -> list[Rule]:
    return [
        Rule(conditions, side, h)
        for conditions in condition_sets_v3()
        for side in ALL_SIDES
        for h in horizons
    ]


def condition_sets_v4() -> list[tuple[Condition, ...]]:
    """Grammar v4's condition sets: the rare 7-day pump alone, then the three-state
    sequence (pump, reversal begun, funding still hot) on its grid."""
    out = [(Condition(PUMP, q),) for q in EXTREME_LEVELS]
    out += [
        (Condition(PUMP, qp), Condition(REVERSAL, qr), Condition(HEAT, qh))
        for qp in SEQUENCE_LEVELS[PUMP]
        for qr in SEQUENCE_LEVELS[REVERSAL]
        for qh in SEQUENCE_LEVELS[HEAT]
    ]
    return out


def rules_v4(horizons: tuple[int, ...] = HORIZONS) -> list[Rule]:
    return [
        Rule(conditions, side, h)
        for conditions in condition_sets_v4()
        for side in SHORT_SIDES
        for h in horizons
    ]


def regime_legs(conditions: tuple[Condition, ...]) -> tuple[Condition, ...]:
    """The legs whose regime must recur in both periods (grammar v3's regime)."""
    return tuple(c for c in conditions if c.feature in REGIME_V3)


def grammar_rules() -> list[Rule]:
    """The cumulative grammar: every rule of v1 to v4."""
    return rules() + rules_v2() + rules_v3() + rules_v4()


def neighbours(conditions: tuple[Condition, ...]) -> list[tuple[Condition, ...]]:
    """The condition with one leg moved to an adjacent level of its tail (the robustness
    gate's plateau check). A level of the extreme grid moves on that grid."""
    low, high = LEVEL_GRID[:4], LEVEL_GRID[4:]
    out = []
    for i, c in enumerate(conditions):
        if c.is_filter:
            continue
        tail = EXTREME_GRID if c.q in EXTREME_GRID else low if c.below else high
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
    feature's values for the rows; month_index points each row to its month's thresholds.
    A filter is met where its column is > 0."""
    hit = np.ones(len(month_index), dtype=bool)
    for c in conditions:
        if c.is_filter:
            hit &= x(c.feature) > 0
            continue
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
    levels: tuple[float, ...] = THRESHOLD_LEVELS,
    min_days: int = MIN_HISTORY_DAYS,
) -> Thresholds:
    """Point-in-time thresholds: for each month, the quantiles of every value of the feature
    decided before the month began (filters have none). `panel` is sorted by
    decision_date."""
    features = tuple(f for f in features if f not in FILTERS)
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
