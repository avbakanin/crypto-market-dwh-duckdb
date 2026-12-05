"""Grammar btc_v1 through gates 1-5 and the perpetual-era check (docs/btc_track.md).

Run from repo root (the pipeline must not be writing the warehouse):
    python -m research.btc_engine

The gates are research.engine's functions on frames of one series, BTCUSDT, per cadence
(1d: one decision a day; 3h: eight). What differs from the cross-sectional engine, all
pre-registered:
- thresholds are quantiles over the discovery decisions only, one value per (feature,
  level) (discovery_thresholds);
- a label is blanked in a period when its exact exit_time reaches the period's end, and no
  label exiting in the holdout is read at all (read_panel);
- the per-contract concentration check is per decision (one contract), the placebo
  permutes within (month, sign of close_to_sma50), the validation bootstrap's blocks are
  max(7, horizon in days) days;
- one BH family over both cadences; de-duplication within a cadence as the engine, across
  cadences by the fire days of rules on the same side;
- a survivor also earns > 0 over the decisions from 2020 (labels with funding).

Records of a first evaluation are append-only in data/research/btc_engine/results.jsonl,
never re-scored; every rule goes into the hypothesis ledger once as btc:<hash>.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Iterable, Sequence
from dataclasses import asdict
from datetime import UTC, date, datetime
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd

from research import btc_grammar as g
from research import engine, grammar, ledger
from research.btc_grammar import BtcRule
from research.config import HOLDOUT_START

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ENGINE_DIR = ledger.RESEARCH_DIR / "btc_engine"
SETTINGS = engine.Settings(
    discovery_start=date(2016, 1, 1), validation_start=date(2022, 1, 1), end=HOLDOUT_START
)
PERP_START = date(2020, 1, 1)  # fct_btc_forward_returns: era 'perpetual', funding settled
LEVELS = grammar.LEVEL_GRID  # every level a rule or its neighbours use
LABELS = {
    "nl": "net_return_long",
    "ns": "net_return_short",
    "mael": "mae_long",
    "maes": "mae_short",
    "mfel": "mfe_long",
    "mfes": "mfe_short",
    "cost": "cost_return",
}
KEY = {"1d": "decision_date", "3h": "decision_time"}


# --- the panel ------------------------------------------------------------------------


def read_panel(con, cadence: str, end: date = HOLDOUT_START) -> pd.DataFrame:
    """Features of the cadence's decisions before `end` with wide labels <name>_<h> and
    exit_<h> (h in the cadence's unit); labels exiting on or after `end` are not read."""
    cut = end.isoformat()
    daily = (g.PLACEBO_REGIME, *g.REGIMES[cadence])
    if cadence == "1d":
        columns = dict.fromkeys((*daily, *g.FEATURES["1d"]))
        select = ", ".join(f"{c}::double as {c}" for c in columns)
        features = con.execute(
            f"select decision_date, {select} from staging.int_btc__features_daily "
            f"where decision_date < '{cut}'"
        ).df()
    else:
        own = ", ".join(f"f.{c}::double as {c}" for c in g.FEATURES["3h"])
        day = ", ".join(f"d.{c}::double as {c}" for c in dict.fromkeys(daily))
        features = con.execute(
            f"select f.decision_time, f.decision_date, {own}, {day} "
            "from staging.int_btc__features_3h as f "
            "left join staging.int_btc__features_daily as d using (decision_date) "
            f"where f.decision_date < '{cut}'"
        ).df()
    hours = [h * g.HORIZON_HOURS[cadence] for h in g.HORIZONS[cadence]]
    labels = con.execute(
        f"select {KEY[cadence]}, horizon_hours, exit_time, "
        + ", ".join(f"{column}::double as {name}" for name, column in LABELS.items())
        + " from marts.fct_btc_forward_returns where cadence = ? "
        f"and horizon_hours in ({', '.join(map(str, hours))}) and exit_time < '{cut}'",
        [cadence],
    ).df()
    return wide_panel(features, labels, cadence)


def wide_panel(features: pd.DataFrame, labels: pd.DataFrame, cadence: str) -> pd.DataFrame:
    key = KEY[cadence]
    labels = labels.assign(h=labels["horizon_hours"] // g.HORIZON_HOURS[cadence])
    wide = labels.pivot(index=key, columns="h", values=[*LABELS, "exit_time"])
    wide.columns = [f"{'exit' if name == 'exit_time' else name}_{h}" for name, h in wide.columns]
    panel = features.merge(wide.reset_index(), on=key, how="left")
    panel["decision_date"] = pd.to_datetime(panel["decision_date"])
    panel["symbol"] = grammar.HEDGE_SYMBOL
    for h in g.HORIZONS[cadence]:
        for name in [*LABELS, "exit"]:
            column = f"{name}_{h}"
            if column not in panel:
                panel[column] = (
                    pd.Series(pd.NaT, index=panel.index, dtype="datetime64[us, UTC]")
                    if name == "exit"
                    else np.nan
                )
    return panel.sort_values(key, kind="stable").reset_index(drop=True)


def discovery_thresholds(
    panel: pd.DataFrame,
    features: Iterable[str],
    start: date,
    end: date,
    levels: Sequence[float] = LEVELS,
    min_days: int = g.MIN_DISCOVERY_DAYS,
) -> grammar.Thresholds:
    """One threshold per (feature, level): the quantile of the feature over the decisions
    in [start, end), the same in every month; NaN with < min_days days with a value."""
    dates = pd.to_datetime(panel["decision_date"])
    months = np.unique(grammar.month_number(dates))
    inside = ((dates >= pd.Timestamp(start)) & (dates < pd.Timestamp(end))).to_numpy()
    values: dict[tuple[str, float], np.ndarray] = {}
    for feature in features:
        x = panel[feature].to_numpy(dtype=float)
        valid = inside & ~np.isnan(x)
        enough = np.unique(dates.to_numpy()[valid]).size >= min_days
        q = np.quantile(x[valid], levels) if enough else np.full(len(levels), np.nan)
        for level, value in zip(levels, q, strict=True):
            values[(feature, level)] = np.full(len(months), value)
    return grammar.Thresholds(months, values)


class BtcFrame(engine.Frame):
    """One period of a BTC panel, with the attributes research.engine's gates read."""

    def __init__(
        self,
        panel: pd.DataFrame,
        th: grammar.Thresholds,
        start: date,
        end: date,
        horizons: Iterable[int],
    ) -> None:
        horizons = sorted(set(horizons))
        dates_all = panel["decision_date"]
        inside = (dates_all >= pd.Timestamp(start)) & (dates_all < pd.Timestamp(end))
        sub = panel.loc[inside].copy().reset_index(drop=True)
        cut = pd.Timestamp(end, tz="UTC")
        for h in horizons:
            late = ~(sub[f"exit_{h}"] < cut)  # exit at or after the end, or none
            for name in LABELS:
                sub.loc[late, f"{name}_{h}"] = np.nan
        self.th = th
        self.panel = sub
        self.n = len(sub)
        self.n_days = (end - start).days
        dates = cast(pd.Series, sub["decision_date"])
        days = dates.to_numpy().astype("datetime64[D]")
        self.day = (days - np.datetime64(start, "D")).astype(np.int64)
        self.day_starts = np.flatnonzero(np.r_[True, self.day[1:] != self.day[:-1]])
        self.year = dates.dt.year.to_numpy()
        self.symbol = np.arange(self.n)  # one contract: concentration is per decision
        self.month_index = th.month_index(dates) if self.n else np.zeros(0, dtype=np.int64)
        regime = np.nan_to_num(np.sign(sub[g.PLACEBO_REGIME].to_numpy(dtype=float)))
        groups = np.column_stack([grammar.month_number(dates), regime])
        self.placebo_groups = np.unique(groups, axis=0, return_inverse=True)[1].ravel()
        self._x: dict[str, np.ndarray] = {}
        keys = [(side, h) for side in g.SIDES for h in horizons]

        def label(side: str, k: int, h: int) -> np.ndarray:  # k: net, MAE, MFE, cost
            return sub[f"{grammar.SIDE_LABELS[side][k]}_{h}"].to_numpy(dtype=float)

        self.net = {(s, h): label(s, 0, h) for s, h in keys}
        self.mae = {(s, h): label(s, 1, h) for s, h in keys}
        self.mfe = {(s, h): label(s, 2, h) for s, h in keys}
        self.cost = {(s, h): label(s, 3, h) for s, h in keys}
        self._base: dict[tuple[str, int], np.ndarray] = {}


def frames(
    panel: pd.DataFrame, rules: list[BtcRule], s: engine.Settings
) -> tuple[BtcFrame, BtcFrame, BtcFrame]:
    """Discovery, validation and both, with the discovery thresholds of the rules' features
    (rules of one cadence)."""
    features = sorted({c.feature for r in rules for c in r.conditions})
    horizons = sorted({r.horizon for r in rules})
    th = discovery_thresholds(panel, features, s.discovery_start, s.validation_start)
    return (
        BtcFrame(panel, th, s.discovery_start, s.validation_start, horizons),
        BtcFrame(panel, th, s.validation_start, s.end, horizons),
        BtcFrame(panel, th, s.discovery_start, s.end, horizons),
    )


# --- gates ----------------------------------------------------------------------------


def horizon_days(rule: BtcRule) -> int:
    return math.ceil(rule.horizon * g.HORIZON_HOURS[rule.cadence] / 24)


def evaluate(disc: BtcFrame, val: BtcFrame, rules: list[BtcRule], s: engine.Settings) -> list:
    """First evaluation of new rules of one cadence: gates 1-2, and the validation
    statistics of those that reach gate 3."""
    discovery = engine.gate1(disc, list[grammar.Rule](rules), s)
    boot = engine.Bootstrap(val.n_days, s.samples, s.seed)
    records = []
    for rule in rules:
        record = {
            "hash": rule.hash,
            "name": rule.name,
            "text": rule.text,
            "definition": rule.definition(),
            **discovery[rule.hash],
            "passed": 0,
        }
        if record["reason"] is None:
            record["passed"] = 1
            record["reason"] = engine.gate2(disc, rule, s)
            if record["reason"] is None:
                record["passed"] = 2
                net = val.net[(rule.side, rule.horizon)]
                rows = val.mask(rule.conditions)
                record.update(engine.validation_of(val, rows, net, horizon_days(rule), boot))
        records.append({k: engine._clean(v) for k, v in record.items()})
    return records


def perpetual_era(full: BtcFrame, rule: BtcRule) -> dict:
    """The rule over the decisions from PERP_START (labels with funding)."""
    net = full.net[(rule.side, rule.horizon)]
    perp = (full.panel["decision_date"] >= pd.Timestamp(PERP_START)).to_numpy()
    hit = full.mask(rule.conditions) & perp & ~np.isnan(net)
    events = int(hit.sum())
    return {"perp_events": events, "perp_mean": float(net[hit].mean()) if events else None}


def passes_perpetual(era: dict, s: engine.Settings) -> bool:
    return era["perp_events"] >= s.min_events and (era["perp_mean"] or 0.0) > 0


def fire_days(full: BtcFrame, rule: BtcRule) -> np.ndarray:
    return np.unique(full.day[full.mask(rule.conditions)])


def across_cadences(
    rules: list[BtcRule], full: dict[str, BtcFrame], max_day_jaccard: float
) -> list[BtcRule]:
    """Rules in order of preference, each already unique within its cadence; a rule is
    dropped when a kept rule of the other cadence on the same side fires on mostly the same
    days (full frames of both cadences start on the same day)."""
    kept: list[tuple[BtcRule, np.ndarray]] = []
    for rule in rules:
        days = fire_days(full[rule.cadence], rule)
        if all(
            other.side != rule.side
            or other.cadence == rule.cadence
            or engine.jaccard(days, other_days) <= max_day_jaccard
            for other, other_days in kept
        ):
            kept.append((rule, days))
    return [rule for rule, _ in kept]


def summary(full: BtcFrame, rule: BtcRule) -> dict:
    """engine.summary, the excess measured against always taking the side."""
    out = engine.summary(full, rule)
    always = float(np.nanmean(full.net[(rule.side, rule.horizon)]))
    return {**out, "always_mean": always, "mean_excess": out["mean_net"] - always}


def run(
    panels: dict[str, pd.DataFrame],
    rules: list[BtcRule],
    known: dict[str, dict],
    s: engine.Settings = SETTINGS,
) -> engine.Outcome:
    """Gates 1-2 for rules not in `known`, gates 3-5 and the perpetual-era check for all."""
    family_rules: dict[str, BtcRule] = {r.hash: r for r in rules}
    for record in known.values():
        family_rules.setdefault(record["hash"], BtcRule.from_definition(record["definition"]))
    by_cadence = {c: [r for r in family_rules.values() if r.cadence == c] for c in g.CADENCES}
    disc, val, full = {}, {}, {}
    new_records: list[dict] = []
    for c, of_c in by_cadence.items():
        if not of_c:
            continue
        disc[c], val[c], full[c] = frames(panels[c], of_c, s)
        new = [r for r in of_c if r.hash not in known]
        new_records += evaluate(disc[c], val[c], new, s)
    records = {**known, **{r["hash"]: r for r in new_records}}

    q = engine.gate3(list(records.values()), s.fdr)
    passed3 = sorted(
        (h for h, qv in q.items() if qv < s.fdr and (records[h]["val_mean"] or 0) > 0),
        key=lambda h: (records[h]["val_p"], -records[h]["val_mean"], h),
    )
    p4: dict[str, float] = {}
    for c in full:
        of_c = [h for h in passed3 if family_rules[h].cadence == c]
        p4 |= dict(
            zip(of_c, engine.placebo(full[c], [family_rules[h] for h in of_c], s), strict=True)
        )
    passed4 = [h for h in passed3 if p4[h] < s.placebo_alpha]
    within: set[str] = set()
    for c in full:
        of_c = [family_rules[h] for h in passed4 if family_rules[h].cadence == c]
        kept_c = engine.deduplicate(
            full[c], list[grammar.Rule](of_c), s.max_jaccard, s.max_day_jaccard
        )
        within |= {r.hash for r in kept_c}
    ordered = [family_rules[h] for h in passed4 if h in within]
    kept = across_cadences(ordered, full, s.max_day_jaccard)
    passed5 = {r.hash for r in kept}
    era = {r.hash: perpetual_era(full[r.cadence], r) for r in kept}
    survived = [r for r in kept if passes_perpetual(era[r.hash], s)]
    passed_perp = {r.hash for r in survived}

    family = [(records[h], family_rules[h]) for h in q if records[h].get("val_events")]
    hits = [engine.validation_hits(val[rule.cadence], rule) for _, rule in family]
    prior = engine.family_prior([r for r, _ in family], hits) if len(family) >= 2 else None

    table = pd.DataFrame(
        [
            {
                **{k: v for k, v in r.items() if k != "definition"},
                "cadence": r["definition"]["cadence"],
                "side": r["definition"]["side"],
                "horizon": r["definition"]["horizon"],
                "bh_q": q.get(h),
                "gate3": h in passed3,
                "placebo_p": p4.get(h),
                "gate4": h in passed4,
                "gate5": h in passed5,
                **era.get(h, {"perp_events": None, "perp_mean": None}),
                "perp": h in passed_perp,
            }
            for h, r in records.items()
        ]
    )
    survivors = [
        {
            "hash": rule.hash,
            "name": rule.name,
            "text": rule.text,
            "cadence": rule.cadence,
            "side": rule.side,
            "definition": rule.definition(),
            **{k: records[rule.hash].get(k) for k in ("disc_events", "disc_mean", "val_events")},
            **{k: records[rule.hash].get(k) for k in ("val_mean", "val_ci_low", "val_ci_high")},
            "val_p": records[rule.hash]["val_p"],
            "bh_q": q[rule.hash],
            "placebo_p": p4[rule.hash],
            **era[rule.hash],
            "full_period": summary(full[rule.cadence], rule),
            "posterior": (
                engine.posterior(
                    records[rule.hash], engine.validation_hits(val[rule.cadence], rule), prior
                )
                if prior
                else None
            ),
        }
        for rule in survived
    ]
    funnel = {
        "grammar_rules": len(rules),
        "evaluated_now": len(new_records),
        "records": len(records),
        "gate1": sum(r["passed"] >= 1 for r in records.values()),
        "gate2": sum(r["passed"] >= 2 for r in records.values()),
        "bh_family": len(q),
        "gate3": len(passed3),
        "gate4": len(passed4),
        "gate5": len(kept),
        "perp": len(survived),
    }
    return engine.Outcome(new_records, table, survivors, funnel, prior)


def funnel_by(table: pd.DataFrame) -> pd.DataFrame:
    """Rules reaching each gate per cadence and side."""
    t = table.assign(gate1=table["passed"] >= 1, gate2=table["passed"] >= 2, rules=True)
    columns = ["rules", "gate1", "gate2", "gate3", "gate4", "gate5", "perp"]
    return pd.DataFrame(t.groupby(["cadence", "side"])[columns].sum()).astype(int)


# --- records on disk ------------------------------------------------------------------


def read_results(engine_dir: Path = ENGINE_DIR) -> dict[str, dict]:
    return engine.read_results(engine_dir)


def record_run(
    outcome: engine.Outcome,
    rules: list[BtcRule],
    run_id: str,
    s: engine.Settings,
    extra: dict,
    engine_dir: Path = ENGINE_DIR,
    ledger_path: Path = ledger.LEDGER,
) -> Path:
    """Ledger first (every rule once, btc:<hash>), then the append-only results, then the
    run's directory with its manifest last."""
    tested = ledger.tested(ledger_path)
    ledger.record(
        [r.name for r in rules if r.name not in tested], "btc_engine", run_id, ledger_path
    )
    engine_dir.mkdir(parents=True, exist_ok=True)
    at = datetime.now(UTC).isoformat(timespec="seconds")
    with (engine_dir / "results.jsonl").open("a", encoding="utf-8", newline="\n") as out:
        for record in outcome.new_records:
            line = {**record, "grammar": g.GRAMMAR, "run_id": run_id, "at": at}
            out.write(json.dumps(line) + "\n")
    out_dir = engine_dir / run_id
    out_dir.mkdir()
    outcome.table.to_parquet(out_dir / "rules.parquet", index=False)
    (out_dir / "survivors.json").write_bytes(
        (json.dumps(outcome.survivors, indent=2) + "\n").encode()
    )
    manifest = {
        "run_id": run_id,
        "grammar": g.GRAMMAR,
        "funnel": outcome.funnel,
        "funnel_by": {
            f"{c}/{side}": row
            for (c, side), row in funnel_by(outcome.table).to_dict("index").items()
        },
        "family_prior": outcome.prior,
        "settings": {k: str(v) if isinstance(v, date) else v for k, v in asdict(s).items()},
        "perp_start": PERP_START.isoformat(),
        **extra,
    }
    (out_dir / "manifest.json").write_bytes((json.dumps(manifest, indent=2) + "\n").encode())
    return out_dir


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BTC track: grammar btc_v1, gates 1-5.")
    parser.add_argument(
        "--warehouse", type=Path, default=PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
    )
    args = parser.parse_args(argv)

    from research.run import git_state

    rules = g.rules()
    with engine.connect(args.warehouse) as con:
        panels = {c: read_panel(con, c) for c in g.CADENCES}
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    outcome = run(panels, rules, read_results())
    extra = {
        "panel_rows": {c: len(p) for c, p in panels.items()},
        "panel_last_decision": {c: str(p["decision_date"].max().date()) for c, p in panels.items()},
        "git": git_state(),
    }
    out_dir = record_run(outcome, rules, run_id, SETTINGS, extra)
    print(json.dumps(outcome.funnel))
    print(funnel_by(outcome.table).to_string())
    for survivor in outcome.survivors:
        print(
            f"{survivor['text']}: val mean {survivor['val_mean']:.4f}, q {survivor['bh_q']:.4f}, "
            f"placebo p {survivor['placebo_p']:.4f}, perp mean {survivor['perp_mean']:.4f}"
        )
    print(f"written: {out_dir}; hypotheses in the ledger: {len(ledger.tested())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
