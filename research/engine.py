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
5. de-duplication (filter): of survivors with event sets of Jaccard > 0.5, the best stays.

Every rule of the grammar is recorded in the hypothesis ledger (research/ledger.py) once,
whatever gate it reaches. Its first evaluation (gates 1-2, validation statistics) is kept
append-only in data/research/engine/results.jsonl and never re-scored: the periods are
fixed, so a weekly run evaluates only rules a new grammar version adds, then re-runs gates
3-5 (they depend on the whole family). A run writes data/research/engine/<run_id>/.
Survivors are candidates, not signals: registration and the forward record come next.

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
LABEL_NAMES = ("nl", "ns", "mael", "maes", "cost")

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
    seed: int = SEED


# --- the panel ------------------------------------------------------------------------


def read_panel(warehouse: Path, horizons: Sequence[int] = grammar.HORIZONS) -> pd.DataFrame:
    """Features of both feature models, wide labels with event costs, sorted by day."""
    import duckdb

    with duckdb.connect(str(warehouse), read_only=True) as con:
        con.execute("set TimeZone = 'UTC'")
        features = con.execute(
            "select f.*, s.* exclude (decision_date, symbol, turnover_rank) "
            "from staging.int_um__features_daily as f "
            "left join staging.int_um__structure_features_daily as s "
            "using (decision_date, symbol)"
        ).df()
        labels = con.execute(
            "select decision_date, symbol, horizon_days, net_return_long::double as nl, "
            "net_return_short::double as ns, mae_long::double as mael, "
            "mae_short::double as maes, cost_return::double as cost "
            "from marts.fct_um_forward_returns "
            f"where horizon_days in ({', '.join(map(str, horizons))})"
        ).df()
        depth = con.execute(
            "select contract_symbol as symbol, trade_date as decision_date, "
            "least(bid_depth_1pct_usdt, ask_depth_1pct_usdt)::double as depth_side_1pct "
            "from staging.int_um__book_depth_daily where hours_present >= 20"
        ).df()
    extra = tuple(c for c in features.columns if c not in ("decision_date", "symbol"))
    panel = event_study.attach_labels(data.feature_panel(features, extra=extra), labels)
    depth["decision_date"] = pd.to_datetime(depth["decision_date"])
    panel = panel.merge(depth, on=["decision_date", "symbol"], how="left")
    return apply_event_costs(panel, horizons)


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
        self.net = {
            (side, h): sub[f"{'nl' if side == 'long' else 'ns'}_{h}"].to_numpy(dtype=float)
            for side in grammar.SIDES
            for h in horizons
        }
        self.mae = {
            (side, h): sub[f"{'mael' if side == 'long' else 'maes'}_{h}"].to_numpy(dtype=float)
            for side in grammar.SIDES
            for h in horizons
        }
        self.cost = {h: sub[f"cost_{h}"].to_numpy(dtype=float) for h in horizons}

    def x(self, feature: str) -> np.ndarray:
        if feature not in self._x:
            self._x[feature] = self.panel[feature].to_numpy(dtype=float)
        return self._x[feature]

    def mask(self, conditions: tuple[grammar.Condition, ...]) -> np.ndarray:
        """Rows meeting every condition (a missing feature or threshold meets none)."""
        hit = np.ones(self.n, dtype=bool)
        for c in conditions:
            threshold = self.th.values[(c.feature, c.q)][self.month_index]
            x = self.x(c.feature)
            hit &= (x < threshold) if c.below else (x > threshold)
        return hit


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
    if not (values - (s.cost_multiple - 1) * frame.cost[rule.horizon][hit]).mean() > 0:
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
    hit = frame.mask(rule.conditions) & ~np.isnan(net)
    events = int(hit.sum())
    if events == 0:
        return {"val_events": 0, "val_days": 0, "val_mean": None, "val_p": 1.0}
    sums = np.bincount(frame.day[hit], weights=net[hit], minlength=boot.n_days)
    counts = np.bincount(frame.day[hit], minlength=boot.n_days).astype(float)
    mean, boot_means = stats.block_bootstrap_sums(sums, counts, boot.index(max(7, rule.horizon)))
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
    records = []
    for rule in rules:
        record = {
            "hash": rule.hash,
            "name": rule.name,
            "text": rule.text,
            "definition": rule.definition(),
            **discovery[rule.hash],
        }
        record["passed"] = 0
        if record["reason"] is None:
            record["passed"] = 1
            record["reason"] = gate2(disc, rule, s)
            if record["reason"] is None:
                record["passed"] = 2
                record.update(validation(val, rule, boot))
        records.append({k: _clean(v) for k, v in record.items()})
    return records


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


def deduplicate(frame: Frame, rules: list[Rule], max_jaccard: float) -> list[Rule]:
    """Rules in order of preference; a rule whose event set overlaps a kept one by more
    than max_jaccard is dropped."""
    kept: list[tuple[Rule, np.ndarray]] = []
    for rule in rules:
        events = np.flatnonzero(frame.mask(rule.conditions))
        if all(
            len(np.intersect1d(events, other, assume_unique=True))
            <= max_jaccard * len(np.union1d(events, other))
            for _, other in kept
        ):
            kept.append((rule, events))
    return [rule for rule, _ in kept]


def summary(frame: Frame, rule: Rule) -> dict:
    """The rule over the whole period (discovery and validation): what a message quotes."""
    column = (rule.side, rule.horizon)
    net, mae = frame.net[column], frame.mae[column]
    hit = frame.mask(rule.conditions) & ~np.isnan(net)
    return {
        "events": int(hit.sum()),
        "days": int(np.unique(frame.day[hit]).size),
        "mean_net": float(net[hit].mean()),
        "median_net": float(np.median(net[hit])),
        "hit_rate": float((net[hit] > 0).mean()),
        "mae_p10": float(np.quantile(mae[hit], 0.10)),
    }


@dataclass
class Outcome:
    new_records: list[dict]  # first evaluations of this run, for results.jsonl
    table: pd.DataFrame  # every record: gates passed in this run
    survivors: list[dict]
    funnel: dict


def run(
    panel: pd.DataFrame, rules: list[Rule], known: dict[str, dict], s: Settings = Settings()
) -> Outcome:
    """Gates 1-2 for rules not in `known` (records of earlier runs), gates 3-5 for all."""
    family_rules = {r.hash: r for r in rules}
    for record in known.values():
        family_rules.setdefault(record["hash"], Rule.from_definition(record["definition"]))
    features = sorted({c.feature for r in family_rules.values() for c in r.conditions})
    horizons = sorted({r.horizon for r in family_rules.values()})
    panel = prepare(panel, features)
    th = grammar.thresholds(panel, tuple(features))
    disc = Frame(panel, th, s.discovery_start, s.validation_start, horizons)
    val = Frame(panel, th, s.validation_start, s.end, horizons)
    full = Frame(panel, th, s.discovery_start, s.end, horizons)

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
    kept = deduplicate(full, [family_rules[h] for h in passed4], s.max_jaccard)
    passed5 = {r.hash for r in kept}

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
    return Outcome(new_records, table, survivors, funnel)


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
    args = parser.parse_args(argv)

    week = week_of(today())
    if args.once_a_week and ran_in_week(week):
        print(f"the engine ran in the week of {week} already")
        return args.nothing_new_exit_code

    from research.run import git_state

    rules = grammar.rules()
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
    print(json.dumps(outcome.funnel))
    for survivor in outcome.survivors:
        print(
            f"{survivor['text']}: val mean {survivor['val_mean']:.4f}, "
            f"q {survivor['bh_q']:.4f}, placebo p {survivor['placebo_p']:.4f}"
        )
    print(f"written: {out_dir}; hypotheses in the ledger: {len(ledger.tested())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
