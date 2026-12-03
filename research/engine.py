"""The hypothesis engine: grammar rules through gates 1-5 (docs/hypothesis_engine.md).

Run from repo root (the pipeline must not be writing the warehouse):
    python -m research.engine
    python -m research.engine --once-a-week --nothing-new-exit-code 99   (the DAG task)

Gates, on fixed periods of the history (the data after them is the spent holdout):
1. discovery (filter): events and days, mean net > 0, MAE p10 above the 3x stop;
2. robustness (filter, same data): neighbouring levels keep the sign, no losing year,
   no contract or day > 20 % of the profit, still > 0 at twice the costs;
3. validation (evidence, next period): block bootstrap by day, Benjamini-Hochberg over
   every rule that ever reached gate 3, across grammar versions;
4. matched placebo (evidence): beats the same rule on labels permuted within (contract,
   month, BTC regime), the placebo protocol of research.run on finer groups;
5. de-duplication (filter): of survivors whose (day, contract) events overlap by Jaccard
   > 0.5, or that take the same side on mostly the same days (Jaccard of event days > 0.5:
   one market situation, one bet), the best stays.

Every rule of the grammar is recorded in the hypothesis ledger (research/ledger.py) once,
whatever gate it reaches. Its first evaluation (gates 1-2, validation statistics) is kept
append-only in data/research/engine/results.jsonl and never re-scored: the periods are
fixed, so a weekly run evaluates only rules a new grammar version adds, then re-runs gates
3-5 (they depend on the whole family). A run writes data/research/engine/<run_id>/.
Survivors register as candidates (signals/candidates.py: a paper record, gates 6-7).
The probability quoted for an entry: empirical Bayes over the gate-3 family (family_prior).

Event costs (decided 2026-11-29): per side the larger of the labels' slippage model and a
book-depth estimate, 0.5 x 1 % x order / min(bid, ask depth within 1 %) on the entry day;
the labels' formula is not changed (the forward test is scored on it).
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd

from research import data, event_study, grammar, ledger, stats
from research.config import HOLDOUT_START, MAINTENANCE_MARGIN, SEED
from research.grammar import Rule

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ENGINE_DIR = ledger.RESEARCH_DIR / "engine"
LABELS_OF = grammar.SIDE_LABELS
LABEL_NAMES = tuple(dict.fromkeys(n for names in LABELS_OF.values() for n in names))

TAKER_FEE_BPS = 5  # dbt var taker_fee_bps
ORDER_USD = 10_000  # dbt var slippage_order_usd
DEPTH_SLIPPAGE_BPS = 0.5 * 100  # walking half of the 1 % band per side


@dataclass(frozen=True)
class Settings:
    """The gates' protocol, fixed before any result is seen; recorded in every manifest."""

    discovery_start: date = date(2020, 1, 1)
    validation_start: date = date(2023, 7, 1)
    end: date = HOLDOUT_START  # labels exiting on or after it are never read
    min_events: int = 30
    min_days: int = 15
    leverage: int = 3  # MAE p10 must stay above this leverage's liquidation distance
    min_year_events: int = 10  # a year with fewer events cannot fail the year check
    max_share: float = 0.20  # of the profit, per contract and per day
    cost_multiple: float = 2.0
    samples: int = 5_000
    fdr: float = 0.05
    placebo_draws: int = 1_000
    placebo_alpha: float = 0.05
    max_jaccard: float = 0.5
    max_day_jaccard: float = 0.5  # of the event days of two rules on the same side
    min_regime_days: int = 60  # grammar v3: decision days of the regime leg, in each period
    seed: int = SEED


# --- the panel ------------------------------------------------------------------------


def connect(warehouse: Path):
    """The warehouse, read-only (fails while the pipeline writes it)."""
    import duckdb

    con = duckdb.connect(str(warehouse), read_only=True)
    con.execute("set TimeZone = 'UTC'")
    return con


def read_features(con, since: date | None = None) -> pd.DataFrame:
    """Features of the feature models and the market regime per (decision day, member),
    with the day's ranks and the core filter (grammar v2)."""
    where = "" if since is None else f"where f.decision_date >= '{since.isoformat()}'"
    features = con.execute(
        "select f.*, s.* exclude (decision_date, symbol, turnover_rank), "
        "r.* exclude (decision_date) "
        "from staging.int_um__features_daily as f "
        "left join staging.int_um__structure_features_daily as s "
        "using (decision_date, symbol) "
        "left join staging.int_market__regime_daily as r using (decision_date) "
        f"{where}"
    ).df()
    extra = tuple(c for c in features.columns if c not in ("decision_date", "symbol"))
    return grammar_features(data.feature_panel(features, extra=extra))


def grammar_features(panel: pd.DataFrame) -> pd.DataFrame:
    """Grammar v2's derived columns: the day's centred rank of the 7-day premium (the other
    ranks come from research.data) and the core filter (1.0 / 0.0); grammar v3's
    alts-vs-BTC regime."""
    panel = panel.copy()
    premium = pd.Series(pd.to_numeric(panel["premium_7d"], errors="coerce"), index=panel.index)
    panel["rank_premium_7d"] = premium.groupby(panel["decision_date"]).rank(pct=True) - 0.5
    rank = np.asarray(pd.to_numeric(panel["turnover_rank"], errors="coerce"), dtype=float)
    history = np.asarray(pd.to_numeric(panel["history_days"], errors="coerce"), dtype=float)
    core = (rank <= grammar.CORE_MAX_RANK) & (history >= grammar.CORE_MIN_HISTORY_DAYS)
    panel[grammar.CORE] = core.astype(float)
    panel["alts_beat_btc_60d"] = alts_beat_btc(panel)
    return panel


def alts_beat_btc(panel: pd.DataFrame) -> pd.Series:
    """Per row: the share of its day's core members, BTCUSDT excluded, whose 60-day return
    (to D-1) beats BTC's; NaN without BTC's return or with fewer than
    grammar.BREADTH_MIN_MEMBERS members with one."""
    day = panel["decision_date"]
    ret = pd.Series(pd.to_numeric(panel["ret_60d"], errors="coerce"), index=panel.index)
    is_btc = panel["symbol"] == grammar.HEDGE_SYMBOL
    btc = ret.where(is_btc).groupby(day).transform("max")
    alt = (panel[grammar.CORE] > 0) & ~is_btc & ret.notna()
    members = cast(pd.Series, alt.groupby(day).transform("sum")).to_numpy(dtype=float)
    beating = cast(pd.Series, (alt & (ret > btc)).groupby(day).transform("sum"))
    enough = (members >= grammar.BREADTH_MIN_MEMBERS) & btc.notna().to_numpy()
    with np.errstate(invalid="ignore", divide="ignore"):
        share = np.where(enough, beating.to_numpy(dtype=float) / members, np.nan)
    return pd.Series(share, index=panel.index, dtype=float)


def read_labels(con, horizons: Sequence[int] = grammar.HORIZONS) -> pd.DataFrame:
    """Wide labels <name>_<h> per (decision day, member), event costs applied, with the
    hedged sides' labels (beta_btc_30d of the decision day)."""
    labels = con.execute(
        "select decision_date, symbol, horizon_days, net_return_long::double as nl, "
        "net_return_short::double as ns, mae_long::double as mael, "
        "mae_short::double as maes, mfe_long::double as mfel, mfe_short::double as mfes, "
        "cost_return::double as cost from marts.fct_um_forward_returns "
        f"where horizon_days in ({', '.join(map(str, horizons))})"
    ).df()
    depth = con.execute(
        "select contract_symbol as symbol, trade_date as decision_date, "
        "least(bid_depth_1pct_usdt, ask_depth_1pct_usdt)::double as depth_side_1pct "
        "from staging.int_um__book_depth_daily where hours_present >= 20"
    ).df()
    keys = labels[["decision_date", "symbol"]].drop_duplicates()
    keys["decision_date"] = pd.to_datetime(keys["decision_date"])
    wide = event_study.attach_labels(keys, labels)
    beta = con.execute(
        "select decision_date, symbol, beta_btc_30d::double as beta_btc_30d "
        "from staging.int_um__features_daily"
    ).df()
    depth["decision_date"] = pd.to_datetime(depth["decision_date"])
    beta["decision_date"] = pd.to_datetime(beta["decision_date"])
    wide = wide.merge(depth, on=["decision_date", "symbol"], how="left")
    wide = apply_event_costs(wide, horizons)
    wide = wide.merge(beta, on=["decision_date", "symbol"], how="left")
    return add_hedged_labels(wide, horizons).drop(columns="beta_btc_30d")


def read_panel(warehouse: Path, horizons: Sequence[int] = grammar.HORIZONS) -> pd.DataFrame:
    """Features of both feature models with wide labels and event costs."""
    with connect(warehouse) as con:
        features = read_features(con)
        labels = read_labels(con, horizons)
    return features.merge(labels, on=["decision_date", "symbol"], how="left")


def apply_event_costs(panel: pd.DataFrame, horizons: Iterable[int]) -> pd.DataFrame:
    """Round trip per event: max(the labels' cost, 2 x (taker fee + depth slippage)); the
    difference comes off both sides' net returns. No depth (before 2023): the labels'."""
    panel = panel.copy()
    depth = panel["depth_side_1pct"].to_numpy(dtype=float)
    with np.errstate(divide="ignore", invalid="ignore"):
        slippage = np.where(depth > 0, DEPTH_SLIPPAGE_BPS * ORDER_USD / depth, np.nan)
    depth_cost = 2 * (TAKER_FEE_BPS + slippage) / 1e4
    for h in horizons:
        cost = panel[f"cost_{h}"].to_numpy(dtype=float)
        event_cost = np.where(np.isnan(cost), np.nan, np.fmax(cost, depth_cost))
        extra = event_cost - cost
        panel[f"nl_{h}"] = panel[f"nl_{h}"].to_numpy(dtype=float) - extra
        panel[f"ns_{h}"] = panel[f"ns_{h}"].to_numpy(dtype=float) - extra
        panel[f"cost_{h}"] = event_cost
    return panel


def hedge_ratio(beta: np.ndarray) -> np.ndarray:
    """BTCUSDT notional per unit of the coin's: beta clipped to [0, max] (the forward test's
    hedge); NaN where beta is missing."""
    return np.clip(beta, 0.0, grammar.HEDGE_MAX_BETA)


def add_hedged_labels(wide: pd.DataFrame, horizons: Iterable[int]) -> pd.DataFrame:
    """Labels of the hedged sides, per unit of the coin's notional: the coin's trade plus
    the opposite BTCUSDT trade of hedge_ratio(beta_btc_30d) on the same day and horizon.
    Net and cost add up; MAE adds up (a bound: the legs' worst moments may differ, the pair
    never does worse); MFE is the larger of two lower bounds, the coin's best with the
    hedge at its worst and the pair's net. BTCUSDT itself and rows without beta: NaN."""
    wide = wide.copy()
    btc_columns = [f"{n}_{h}" for h in horizons for n in ("nl", "ns", "mael", "maes", "cost")]
    btc = wide.loc[wide["symbol"] == grammar.HEDGE_SYMBOL, ["decision_date", *btc_columns]]
    hedge = wide[["decision_date"]].merge(
        btc.rename(columns={c: f"btc_{c}" for c in btc_columns}), on="decision_date", how="left"
    )
    ratio = hedge_ratio(wide["beta_btc_30d"].to_numpy(dtype=float))
    ratio[wide["symbol"].to_numpy() == grammar.HEDGE_SYMBOL] = np.nan
    for h in horizons:
        leg = {n: hedge[f"btc_{n}_{h}"].to_numpy(dtype=float) for n in ("nl", "ns", "mael", "maes")}
        own = {n: wide[f"{n}_{h}"].to_numpy(dtype=float) for n in ("nl", "ns", "mael", "maes")}
        nlh = own["nl"] + ratio * leg["ns"]
        nsh = own["ns"] + ratio * leg["nl"]
        wide[f"nlh_{h}"] = nlh
        wide[f"nsh_{h}"] = nsh
        wide[f"maelh_{h}"] = own["mael"] + ratio * leg["maes"]
        wide[f"maesh_{h}"] = own["maes"] + ratio * leg["mael"]
        mfel = wide[f"mfel_{h}"].to_numpy(dtype=float)
        mfes = wide[f"mfes_{h}"].to_numpy(dtype=float)
        wide[f"mfelh_{h}"] = np.maximum(mfel + ratio * leg["maes"], nlh)
        wide[f"mfesh_{h}"] = np.maximum(mfes + ratio * leg["mael"], nsh)
        btc_cost = hedge[f"btc_cost_{h}"].to_numpy(dtype=float)
        wide[f"costh_{h}"] = wide[f"cost_{h}"].to_numpy(dtype=float) + ratio * btc_cost
    return wide


class Frame:
    """One period of the panel as arrays. Labels whose exit reaches the period's end are
    blanked (research.data.drop_holdout), so no period reads the next one."""

    def __init__(
        self,
        panel: pd.DataFrame,
        th: grammar.Thresholds,
        start: date,
        end: date,
        horizons: Iterable[int],
    ) -> None:
        horizons = sorted(set(horizons))
        rows = panel.loc[panel["decision_date"] >= pd.Timestamp(start)]
        sub = data.drop_holdout(rows, end, horizons, LABEL_NAMES).reset_index(drop=True)
        self.th = th
        self.panel = sub
        self.n = len(sub)
        self.n_days = (end - start).days
        dates = cast(pd.Series, sub["decision_date"])
        days = dates.to_numpy().astype("datetime64[D]")
        self.day = (days - np.datetime64(start, "D")).astype(np.int64)
        self.day_starts = np.flatnonzero(np.r_[True, self.day[1:] != self.day[:-1]])
        self.year = dates.dt.year.to_numpy()
        self.symbol = pd.factorize(sub["symbol"])[0]
        self.month_index = th.month_index(dates) if self.n else np.zeros(0, dtype=np.int64)
        regime = np.sign(sub["btc_close_to_sma50"].to_numpy(dtype=float))
        groups = np.column_stack([self.symbol, grammar.month_number(dates), np.nan_to_num(regime)])
        self.placebo_groups = np.unique(groups, axis=0, return_inverse=True)[1].ravel()
        self._x: dict[str, np.ndarray] = {}

        def label(name: str, h: int) -> np.ndarray:
            column = f"{name}_{h}"  # a panel without hedged labels: the hedged sides never hit
            return sub[column].to_numpy(dtype=float) if column in sub else np.full(self.n, np.nan)

        keys = [(side, h) for side in grammar.ALL_SIDES for h in horizons]
        self.net = {(s, h): label(LABELS_OF[s][0], h) for s, h in keys}
        self.mae = {(s, h): label(LABELS_OF[s][1], h) for s, h in keys}
        self.mfe = {(s, h): label(LABELS_OF[s][2], h) for s, h in keys}
        self.cost = {(s, h): label(LABELS_OF[s][3], h) for s, h in keys}
        self._base: dict[tuple[str, int], np.ndarray] = {}

    def x(self, feature: str) -> np.ndarray:
        if feature not in self._x:
            self._x[feature] = self.panel[feature].to_numpy(dtype=float)
        return self._x[feature]

    def mask(self, conditions: tuple[grammar.Condition, ...]) -> np.ndarray:
        """Rows meeting every condition (a missing feature or threshold meets none)."""
        return grammar.mask(self.th, self.month_index, self.x, conditions)

    def base(self, column: tuple[str, int]) -> np.ndarray:
        """Per row: the mean net of every member of its day on that side and horizon (the
        day's random member; what a rule earns beyond it is selection, not the market)."""
        if column not in self._base:
            net = self.net[column]
            valid = ~np.isnan(net)
            sums = np.bincount(self.day[valid], weights=net[valid], minlength=self.n_days)
            counts = np.bincount(self.day[valid], minlength=self.n_days)
            with np.errstate(invalid="ignore", divide="ignore"):
                self._base[column] = (sums / counts)[self.day]
        return self._base[column]


def prepare(panel: pd.DataFrame, features: Iterable[str]) -> pd.DataFrame:
    panel = panel.sort_values(["decision_date", "symbol"], kind="stable").reset_index(drop=True)
    panel["decision_date"] = pd.to_datetime(panel["decision_date"])
    for f in features:
        panel[f] = pd.Series(pd.to_numeric(panel[f], errors="coerce"), index=panel.index).astype(
            float
        )
    return panel


# --- gates 1-2 and the validation statistics: once per rule ---------------------------


def _clean(value: object) -> object:
    if isinstance(value, float | np.floating):
        return None if math.isnan(value) else float(value)
    if isinstance(value, np.integer):
        return int(value)
    return value


def gate1(frame: Frame, rules: list[Rule], s: Settings) -> dict[str, dict]:
    """Discovery statistics of every rule, vectorized over condition sets: {hash: record}."""
    if not rules:
        return {}
    by_conditions: dict[tuple, list[Rule]] = {}
    for rule in rules:
        by_conditions.setdefault(rule.conditions, []).append(rule)
    columns = sorted({(r.side, r.horizon) for r in rules})
    net = np.column_stack([frame.net[c] for c in columns])
    valid = ~np.isnan(net)
    net0 = np.where(valid, net, 0.0)
    stop = -(1 / s.leverage - MAINTENANCE_MARGIN)
    out: dict[str, dict] = {}
    condition_list = list(by_conditions)
    for start in range(0, len(condition_list), 64):
        chunk = condition_list[start : start + 64]
        masks = np.stack([frame.mask(c) for c in chunk])
        weights = masks.astype(float)
        sums, counts = weights @ net0, weights @ valid.astype(float)
        for j, column in enumerate(columns):
            hit = masks & valid[:, j]
            days = (
                np.logical_or.reduceat(hit, frame.day_starts, axis=1).sum(axis=1)
                if frame.n
                else np.zeros(len(chunk), dtype=int)
            )
            for k, conditions in enumerate(chunk):
                for rule in by_conditions[conditions]:
                    if (rule.side, rule.horizon) != column:
                        continue
                    events = int(counts[k, j])
                    mean = sums[k, j] / events if events else float("nan")
                    record = {"disc_events": events, "disc_days": int(days[k]), "disc_mean": mean}
                    if events < s.min_events or days[k] < s.min_days:
                        record["reason"] = "events"
                    elif not mean > 0:
                        record["reason"] = "mean"
                    else:
                        mae_p10 = float(np.quantile(frame.mae[column][hit[k]], 0.10))
                        record["disc_mae_p10"] = mae_p10
                        record["reason"] = None if mae_p10 > stop else "mae"
                    out[rule.hash] = record
    return out


def gate2(frame: Frame, rule: Rule, s: Settings) -> str | None:
    """None when the rule is robust on the discovery data, else the failed check."""
    column = (rule.side, rule.horizon)
    net = frame.net[column]
    valid = ~np.isnan(net)
    for moved in grammar.neighbours(rule.conditions):
        values = net[frame.mask(moved) & valid]
        if not (len(values) and values.mean() > 0):
            return "neighbour"
    hit = frame.mask(rule.conditions) & valid
    values = net[hit]
    for year in np.unique(frame.year[hit]):
        in_year = values[frame.year[hit] == year]
        if len(in_year) >= s.min_year_events and in_year.mean() < 0:
            return "year"
    total = values.sum()
    for keys in (frame.symbol[hit], frame.day[hit]):
        if np.bincount(keys, weights=values).max() > s.max_share * total:
            return "concentration"
    if not (values - (s.cost_multiple - 1) * frame.cost[column][hit]).mean() > 0:
        return "costs"
    return None


@dataclass
class Bootstrap:
    """Day resamples of one period, shared by every rule with the same block length."""

    n_days: int
    samples: int
    seed: int
    _index: dict[int, np.ndarray] = field(default_factory=dict)

    def index(self, block: int) -> np.ndarray:
        if block not in self._index:
            self._index[block] = stats.bootstrap_index(self.n_days, block, self.samples, self.seed)
        return self._index[block]


def validation(frame: Frame, rule: Rule, boot: Bootstrap) -> dict:
    """Mean net on the validation period, its interval and a one-sided p of mean <= 0 from
    the block-bootstrap standard error (normal: resolves the small p-values BH needs)."""
    net = frame.net[(rule.side, rule.horizon)]
    return validation_of(frame, frame.mask(rule.conditions), net, rule.horizon, boot)


def validation_of(
    frame: Frame, rows: np.ndarray, net: np.ndarray, horizon: int, boot: Bootstrap
) -> dict:
    """validation() of any positions: `rows` of the frame, their net of that horizon."""
    hit = rows & ~np.isnan(net)
    events = int(hit.sum())
    if events == 0:
        return {"val_events": 0, "val_days": 0, "val_mean": None, "val_p": 1.0}
    sums = np.bincount(frame.day[hit], weights=net[hit], minlength=boot.n_days)
    counts = np.bincount(frame.day[hit], minlength=boot.n_days).astype(float)
    mean, boot_means = stats.block_bootstrap_sums(sums, counts, boot.index(max(7, horizon)))
    se = float(np.std(boot_means, ddof=1))
    p = 0.5 * math.erfc(mean / se / math.sqrt(2)) if se > 0 else float(mean <= 0)
    low, high = np.percentile(boot_means, [2.5, 97.5])
    return {
        "val_events": events,
        "val_days": int(np.count_nonzero(counts)),
        "val_mean": mean,
        "val_ci_low": float(low),
        "val_ci_high": float(high),
        "val_p": p,
    }


def evaluate(disc: Frame, val: Frame, rules: list[Rule], s: Settings) -> list[dict]:
    """First evaluation of new rules: gates 1-2, and validation statistics for those that
    reach gate 3. `passed` is the highest of gates 1-2 passed."""
    discovery = gate1(disc, rules, s)
    boot = Bootstrap(val.n_days, s.samples, s.seed)
    days_of: dict[tuple, tuple[int, int]] = {}
    records = []
    for rule in rules:
        record = {
            "hash": rule.hash,
            "name": rule.name,
            "text": rule.text,
            "definition": rule.definition(),
            **discovery[rule.hash],
        }
        legs = grammar.regime_legs(rule.conditions)
        if legs:  # grammar v3: the regime must recur in both periods (part of gate 1)
            if legs not in days_of:
                days_of[legs] = (regime_days(disc, legs), regime_days(val, legs))
            record["regime_days_disc"], record["regime_days_val"] = days_of[legs]
            if record["reason"] is None and min(days_of[legs]) < s.min_regime_days:
                record["reason"] = "regime_days"
        record["passed"] = 0
        if record["reason"] is None:
            record["passed"] = 1
            record["reason"] = gate2(disc, rule, s)
            if record["reason"] is None:
                record["passed"] = 2
                record.update(validation(val, rule, boot))
        records.append({k: _clean(v) for k, v in record.items()})
    return records


def regime_days(frame: Frame, legs: tuple[grammar.Condition, ...]) -> int:
    """Decision days of the period on which the regime legs hold (features only, no
    labels: counting them in validation reads nothing a rule earns)."""
    return int(np.unique(frame.day[frame.mask(legs)]).size)


# --- gates 3-5: over the whole family, every run --------------------------------------


def gate3(records: list[dict], fdr: float) -> dict[str, float]:
    """BH-adjusted p of every record that reached gate 3 (the family: all of them, from
    every grammar version): {hash: q}."""
    family = [r for r in records if r.get("val_p") is not None]
    adjusted = stats.benjamini_hochberg([r["val_p"] for r in family])
    return {r["hash"]: q for r, q in zip(family, adjusted, strict=True)}


def placebo(frame: Frame, rules: list[Rule], s: Settings) -> list[float]:
    """p of each rule's mean against the same rule on labels permuted within (contract,
    month, BTC regime): the share of draws at or above the observed mean."""
    if not rules:
        return []
    columns = sorted({(r.side, r.horizon) for r in rules})
    col = [columns.index((r.side, r.horizon)) for r in rules]
    net = np.column_stack([frame.net[c] for c in columns])
    valid = ~np.isnan(net)
    net0, valid_f = np.where(valid, net, 0.0), valid.astype(float)
    weights = np.stack([frame.mask(r.conditions) for r in rules]).astype(float)
    rows = np.arange(len(rules))

    def means(perm: np.ndarray | None) -> np.ndarray:
        n0, v = (net0, valid_f) if perm is None else (net0[perm], valid_f[perm])
        with np.errstate(invalid="ignore", divide="ignore"):
            return ((weights @ n0) / (weights @ v))[rows, col]

    observed = means(None)
    rng = np.random.default_rng(s.seed)
    groups = frame.placebo_groups
    slots = np.argsort(groups, kind="stable")
    above = np.zeros(len(rules))
    for _ in range(s.placebo_draws):
        above += means(stats.permutation_within(groups, rng, slots)) >= observed
    return ((1 + above) / (1 + s.placebo_draws)).tolist()


def deduplicate(
    frame: Frame, rules: list[Rule], max_jaccard: float, max_day_jaccard: float
) -> list[Rule]:
    """Rules in order of preference; a rule is dropped when its (day, contract) events
    overlap a kept rule's by more than max_jaccard (Jaccard), or when it takes the same side
    as a kept rule on mostly the same days (Jaccard of the event days > max_day_jaccard):
    other coins on the days of the same market situation are the same bet (source note 145:
    the daily results of such rules move together, whatever the coins or the horizon)."""
    kept: list[tuple[Rule, np.ndarray, np.ndarray]] = []
    for rule in rules:
        hit = frame.mask(rule.conditions)
        events, days = np.flatnonzero(hit), np.unique(frame.day[hit])
        if all(
            jaccard(events, other) <= max_jaccard
            and (rule.side != other_rule.side or jaccard(days, other_days) <= max_day_jaccard)
            for other_rule, other, other_days in kept
        ):
            kept.append((rule, events, days))
    return [rule for rule, _, _ in kept]


def jaccard(a: np.ndarray, b: np.ndarray) -> float:
    """Of two sorted sets of unique integers."""
    union = len(np.union1d(a, b))
    return len(np.intersect1d(a, b, assume_unique=True)) / union if union else 0.0


def summary(frame: Frame, rule: Rule) -> dict:
    """The rule over the whole period (discovery and validation): what a message quotes."""
    column = (rule.side, rule.horizon)
    net, mae, mfe = frame.net[column], frame.mae[column], frame.mfe[column]
    hit = frame.mask(rule.conditions) & ~np.isnan(net)
    return {
        "events": int(hit.sum()),
        "days": int(np.unique(frame.day[hit]).size),
        "mean_net": float(net[hit].mean()),
        "median_net": float(np.median(net[hit])),
        "hit_rate": float((net[hit] > 0).mean()),
        "mean_excess": float(np.nanmean(net[hit] - frame.base(column)[hit])),
        "mae_p10": float(np.quantile(mae[hit], 0.10)),
        "mfe_median": float(np.nanmedian(mfe[hit])),
    }


# --- probability of an entry: empirical Bayes over the gate-3 family ------------------


def family_prior(records: list[dict], hits: list[tuple[float, int]]) -> dict:
    """Priors from every rule that reached gate 3 (selected on discovery, so its validation
    numbers are unbiased): normal for the mean net, beta for the hit rate, by the method of
    moments; the effective size of a rule's evidence is its number of event days. `records`
    hold the validation statistics, `hits` validation_hits() of the same rules."""
    means = np.array([r["val_mean"] for r in records], dtype=float)
    se = np.array([standard_error(r) for r in records], dtype=float)
    tau2 = max(float(np.var(means, ddof=1)) - float(np.mean(se**2)), 1e-6)
    rates = np.array([h for h, _ in hits], dtype=float)
    days = np.maximum(np.array([d for _, d in hits], dtype=float), 1)
    p = float(rates.mean())
    between = float(np.var(rates, ddof=1)) - float(np.mean(p * (1 - p) / days))
    concentration = 1_000.0 if between <= 0 else min(max(p * (1 - p) / between - 1, 2.0), 1e3)
    return {
        "rules": len(records),
        "mean": float(means.mean()),
        "sd": math.sqrt(tau2),
        "hit_alpha": p * concentration,
        "hit_beta": (1 - p) * concentration,
    }


def standard_error(record: dict) -> float:
    """Of the validation mean, from its 95 % bootstrap interval."""
    return (record["val_ci_high"] - record["val_ci_low"]) / (2 * 1.959964)


def validation_hits(val: Frame, rule: Rule) -> tuple[float, int]:
    """Hit rate of the validation events and their number of distinct days."""
    return hits_of(val, val.mask(rule.conditions), val.net[(rule.side, rule.horizon)])


def hits_of(val: Frame, rows: np.ndarray, net: np.ndarray) -> tuple[float, int]:
    """validation_hits() of any positions."""
    hit = rows & ~np.isnan(net)
    if not hit.any():
        return 0.5, 0
    return float((net[hit] > 0).mean()), int(np.unique(val.day[hit]).size)


def posterior(record: dict, hits: tuple[float, int], prior: dict) -> dict:
    """The rule's validation evidence on the family prior (the winner's curse shrinkage):
    mean net normal, hit rate beta. p_edge = P(mean net > 0), p_hit = expected hit rate."""
    se2 = standard_error(record) ** 2
    weight = prior["sd"] ** 2 / (prior["sd"] ** 2 + se2)
    mean = prior["mean"] + weight * (record["val_mean"] - prior["mean"])
    sd = math.sqrt(weight * se2)
    rate, days = hits
    alpha = prior["hit_alpha"] + rate * days
    beta = prior["hit_beta"] + (1 - rate) * days
    return {
        "mean": mean,
        "sd": sd,
        "p_edge": normal_cdf(mean / sd),
        "hit_alpha": alpha,
        "hit_beta": beta,
        "p_hit": alpha / (alpha + beta),
    }


def normal_cdf(z: float) -> float:
    return 0.5 * math.erfc(-z / math.sqrt(2))


def frames(panel: pd.DataFrame, rules: list[Rule], s: Settings) -> tuple[Frame, Frame, Frame]:
    """Discovery, validation and the whole period, with the thresholds of the rules'
    features."""
    features = sorted({c.feature for r in rules for c in r.conditions})
    horizons = sorted({r.horizon for r in rules})
    panel = prepare(panel, features)
    th = grammar.thresholds(panel, tuple(features))
    return (
        Frame(panel, th, s.discovery_start, s.validation_start, horizons),
        Frame(panel, th, s.validation_start, s.end, horizons),
        Frame(panel, th, s.discovery_start, s.end, horizons),
    )


def gate3_family(records: dict[str, dict]) -> list[Rule]:
    """The rules of every record that reached gate 3 (the empirical-Bayes family)."""
    return [
        Rule.from_definition(r["definition"])
        for r in records.values()
        if r.get("val_p") is not None
    ]


@dataclass
class Outcome:
    new_records: list[dict]  # first evaluations of this run, for results.jsonl
    table: pd.DataFrame  # every record: gates passed in this run
    survivors: list[dict]
    funnel: dict
    prior: dict | None  # of the gate-3 family; None while it has fewer than 2 rules


def run(
    panel: pd.DataFrame, rules: list[Rule], known: dict[str, dict], s: Settings = Settings()
) -> Outcome:
    """Gates 1-2 for rules not in `known` (records of earlier runs), gates 3-5 for all."""
    family_rules = {r.hash: r for r in rules}
    for record in known.values():
        family_rules.setdefault(record["hash"], Rule.from_definition(record["definition"]))
    disc, val, full = frames(panel, list(family_rules.values()), s)

    new = [r for r in rules if r.hash not in known]
    new_records = evaluate(disc, val, new, s)
    records = {**known, **{r["hash"]: r for r in new_records}}

    q = gate3(list(records.values()), s.fdr)
    passed3 = sorted(
        (h for h, qv in q.items() if qv < s.fdr and (records[h]["val_mean"] or 0) > 0),
        key=lambda h: (records[h]["val_p"], -records[h]["val_mean"], h),
    )
    p4 = dict(zip(passed3, placebo(full, [family_rules[h] for h in passed3], s), strict=True))
    passed4 = [h for h in passed3 if p4[h] < s.placebo_alpha]
    kept = deduplicate(full, [family_rules[h] for h in passed4], s.max_jaccard, s.max_day_jaccard)
    passed5 = {r.hash for r in kept}
    # The prior's family: gate-3 rules with validation events (a rule may reach gate 3 and
    # never fire in validation: it stays in BH with p = 1 but has no mean to pool).
    family = [(records[h], family_rules[h]) for h in q if records[h].get("val_events")]
    prior = (
        family_prior([r for r, _ in family], [validation_hits(val, rule) for _, rule in family])
        if len(family) >= 2
        else None
    )

    table = pd.DataFrame(
        [
            {
                **{k: v for k, v in r.items() if k != "definition"},
                "side": r["definition"]["side"],
                "horizon": r["definition"]["horizon"],
                "bh_q": q.get(h),
                "gate3": h in passed3,
                "placebo_p": p4.get(h),
                "gate4": h in passed4,
                "gate5": h in passed5,
            }
            for h, r in records.items()
        ]
    )
    survivors = [
        {
            "hash": rule.hash,
            "name": rule.name,
            "text": rule.text,
            "definition": rule.definition(),
            **{k: records[rule.hash].get(k) for k in ("disc_events", "disc_mean", "val_events")},
            **{k: records[rule.hash].get(k) for k in ("val_mean", "val_ci_low", "val_ci_high")},
            "val_p": records[rule.hash]["val_p"],
            "bh_q": q[rule.hash],
            "placebo_p": p4[rule.hash],
            "full_period": summary(full, rule),
            "posterior": (
                posterior(records[rule.hash], validation_hits(val, rule), prior) if prior else None
            ),
        }
        for rule in kept
    ]
    funnel = {
        "grammar_rules": len(rules),
        "evaluated_now": len(new),
        "records": len(records),
        "gate1": sum(r["passed"] >= 1 for r in records.values()),
        "gate2": sum(r["passed"] >= 2 for r in records.values()),
        "bh_family": len(q),
        "gate3": len(passed3),
        "gate4": len(passed4),
        "gate5": len(kept),
    }
    return Outcome(new_records, table, survivors, funnel, prior)


# --- records on disk ------------------------------------------------------------------


def read_results(engine_dir: Path = ENGINE_DIR) -> dict[str, dict]:
    path = engine_dir / "results.jsonl"
    if not path.is_file():
        return {}
    lines = path.read_text(encoding="utf-8").splitlines()
    return {r["hash"]: r for r in (json.loads(line) for line in lines if line)}


def record_run(
    outcome: Outcome,
    rules: list[Rule],
    run_id: str,
    week: date,
    s: Settings,
    extra: dict,
    engine_dir: Path = ENGINE_DIR,
    ledger_path: Path = ledger.LEDGER,
) -> Path:
    """Ledger first (every rule of the grammar, once), then the append-only results, then
    the run's directory with its manifest last."""
    tested = ledger.tested(ledger_path)
    ledger.record([r.name for r in rules if r.name not in tested], "engine", run_id, ledger_path)
    engine_dir.mkdir(parents=True, exist_ok=True)
    at = datetime.now(UTC).isoformat(timespec="seconds")
    with (engine_dir / "results.jsonl").open("a", encoding="utf-8", newline="\n") as out:
        for record in outcome.new_records:
            line = {**record, "grammar_version": grammar.GRAMMAR_VERSION, "run_id": run_id}
            out.write(json.dumps({**line, "at": at}) + "\n")
    out_dir = engine_dir / run_id
    out_dir.mkdir()
    outcome.table.to_parquet(out_dir / "rules.parquet", index=False)
    (out_dir / "survivors.json").write_bytes(
        (json.dumps(outcome.survivors, indent=2) + "\n").encode()
    )
    manifest = {
        "run_id": run_id,
        "week": week.isoformat(),
        "grammar_version": grammar.GRAMMAR_VERSION,
        "funnel": outcome.funnel,
        "family_prior": outcome.prior,
        "settings": {k: str(v) if isinstance(v, date) else v for k, v in asdict(s).items()},
        **extra,
    }
    (out_dir / "manifest.json").write_bytes((json.dumps(manifest, indent=2) + "\n").encode())
    return out_dir


def week_of(day: date) -> date:
    """The Sunday that starts the engine's week of `day` (Sunday .. Saturday)."""
    return day - timedelta(days=(day.weekday() + 1) % 7)


def ran_in_week(week: date, engine_dir: Path = ENGINE_DIR) -> bool:
    for path in engine_dir.glob("*/manifest.json"):
        if json.loads(path.read_text(encoding="utf-8")).get("week") == week.isoformat():
            return True
    return False


def utc_today() -> date:
    return datetime.now(UTC).date()


def main(argv: Sequence[str] | None = None, today: Callable[[], date] = utc_today) -> int:
    parser = argparse.ArgumentParser(description="Hypothesis engine: gates 1-5.")
    parser.add_argument("--once-a-week", action="store_true", help="skip if run this week")
    parser.add_argument("--nothing-new-exit-code", type=int, default=0)
    parser.add_argument(
        "--warehouse", type=Path, default=PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
    )
    parser.add_argument(
        "--candidates-dir", type=Path, default=PROJECT_ROOT / "data" / "signals" / "candidates"
    )
    args = parser.parse_args(argv)

    week = week_of(today())
    if args.once_a_week and ran_in_week(week):
        print(f"the engine ran in the week of {week} already")
        return args.nothing_new_exit_code

    from research.run import git_state

    rules = grammar.grammar_rules()
    s = Settings()
    panel = read_panel(args.warehouse)
    ledger.backfill()
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    outcome = run(panel, rules, read_results(), s)
    extra = {
        "panel_last_decision": str(panel["decision_date"].max().date()),
        "git": git_state(),
    }
    out_dir = record_run(outcome, rules, run_id, week, s, extra)
    from signals import candidates

    registry = args.candidates_dir / "registry.jsonl"
    new = candidates.register(outcome.survivors, run_id, today(), registry)
    print(json.dumps(outcome.funnel))
    print(f"registered as candidates: {len(new)} (entries from the next decision day)")
    if new:
        from research import instruments

        for decision in instruments.run(
            panel, args.candidates_dir, read_results(), today(), run_id
        ):
            print(instruments.describe(decision))
    for survivor in outcome.survivors:
        print(
            f"{survivor['text']}: val mean {survivor['val_mean']:.4f}, "
            f"q {survivor['bh_q']:.4f}, placebo p {survivor['placebo_p']:.4f}"
        )
    print(f"written: {out_dir}; hypotheses in the ledger: {len(ledger.tested())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
