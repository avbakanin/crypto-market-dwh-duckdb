"""Grammar btc_v1 of the BTC track (docs/btc_track.md, "Grammar btc_v1"), pre-registered
before its first run and fixed: a new idea is a new grammar version, never an edit here.

A rule times one series, BTCUSDT: a condition on one or two BTC features of a decision,
a side (long or short) and a horizon, on one of two cadences:
- 1d: the daily decision (D 00:07 UTC, int_btc__features_daily), horizons 1 / 3 / 7 / 14
  days;
- 3h: every run (T = 00:07 .. 21:07 UTC, int_btc__features_3h), horizons 4 / 12 / 24
  hours; its regime legs are daily features of the decision's day.

A condition compares a feature with a quantile of that feature over the discovery period
only (2016-01-01 .. 2021-12-31, the decisions of the rule's cadence): one fixed threshold
per (feature, level), never refitted. A feature with fewer than MIN_DISCOVERY_DAYS days with
a value in discovery has no threshold and its rules never fire.

Rules:
- single conditions: each condition feature at q10 / q20 (below) and q80 / q90 (above);
- regime pairs: a regime leg at q30 / q70 (its low or high third) and a condition feature
  (not the regime itself) at q20 / q80.
Both sides, every horizon of the cadence. Neighbouring levels for the robustness gate come
from the main grammar's grid (research.grammar.neighbours).
"""

from __future__ import annotations

from dataclasses import dataclass

from research.grammar import Condition, Rule

GRAMMAR = "btc_v1"
THRESHOLD_METHOD = "discovery_quantiles_v1"  # part of every rule's hash
PREFIX = "btc"  # the rule family in the hypothesis ledger: btc:<hash>

CADENCES = ("1d", "3h")
SIDES = ("long", "short")
HORIZONS = {"1d": (1, 3, 7, 14), "3h": (4, 12, 24)}  # days for 1d, hours for 3h
HORIZON_UNIT = {"1d": "d", "3h": "h"}
HORIZON_HOURS = {"1d": 24, "3h": 1}  # hours per horizon unit (fct_btc_forward_returns)
SINGLE_LEVELS = (0.10, 0.20, 0.80, 0.90)
REGIME_LEVELS = (0.30, 0.70)
PAIR_LEVELS = (0.20, 0.80)
MIN_DISCOVERY_DAYS = 365

# Condition features, per cadence.
DAILY = (
    # momentum
    "ret_1d", "ret_7d", "ret_30d", "ret_90d",
    # trend
    "close_to_sma20", "close_to_sma200", "sma50_to_sma200",
    # volatility
    "rv_30d", "rv_7d_to_90d",
    # position
    "drawdown_365d", "range_pos_30d",
    # perpetual positioning (from 2020-02; open interest and long/short from 2020-09)
    "funding_7d", "funding_z_30d", "oi_chg_7d", "global_ls_chg_7d", "taker_buy_share_7d",
    "premium_7d",
    # macro
    "vix_chg_7d", "spx_ret_30d", "dgs10_chg_30d",
)  # fmt: skip
INTRADAY = (
    "ret_3h", "ret_12h", "ret_24h", "ret_72h", "rv_24h_to_30d", "close_to_sma24h",
    "close_to_sma168h", "range_pos_24h",
    # perpetual (from 2020)
    "premium_24h", "taker_buy_share_24h", "volume_ratio_3h", "oi_chg_24h",
)  # fmt: skip
FEATURES = {"1d": DAILY, "3h": INTRADAY}
# Regime legs (trend, volatility, risk appetite), per cadence; daily features.
REGIMES = {"1d": ("close_to_sma200", "rv_30d", "vix"), "3h": ("close_to_sma200", "rv_30d")}
# The placebo's regime: permutation within (month, sign of this daily feature).
PLACEBO_REGIME = "close_to_sma50"


@dataclass(frozen=True)
class BtcRule(Rule):
    cadence: str = "1d"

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
    def name(self) -> str:
        return f"{PREFIX}:{self.hash}"

    @property
    def text(self) -> str:
        legs = " and ".join(c.text for c in self.conditions)
        unit = HORIZON_UNIT[self.cadence]
        return f"BTC {self.cadence}: {legs} -> {self.side} {self.horizon}{unit}"

    @classmethod
    def from_definition(cls, definition: dict) -> BtcRule:
        conditions = tuple(Condition(f, float(q)) for f, q in definition["conditions"])
        return cls(
            conditions, definition["side"], int(definition["horizon"]), definition["cadence"]
        )


def condition_sets(cadence: str) -> list[tuple[Condition, ...]]:
    singles = [(Condition(f, q),) for f in FEATURES[cadence] for q in SINGLE_LEVELS]
    pairs = [
        (Condition(r, qr), Condition(f, qf))
        for r in REGIMES[cadence]
        for f in FEATURES[cadence]
        if f != r
        for qr in REGIME_LEVELS
        for qf in PAIR_LEVELS
    ]
    return singles + pairs


def rules(cadence: str | None = None) -> list[BtcRule]:
    """Every rule of btc_v1 (of one cadence when given)."""
    return [
        BtcRule(conditions, side, h, c)
        for c in (CADENCES if cadence is None else (cadence,))
        for conditions in condition_sets(c)
        for side in SIDES
        for h in HORIZONS[c]
    ]


def features(cadence: str) -> tuple[str, ...]:
    """Every feature a rule of the cadence reads."""
    return tuple(dict.fromkeys(REGIMES[cadence] + FEATURES[cadence]))
