"""Which instrument trades a candidate's market bet (docs/hypothesis_engine.md).

The candidates of the first engine run time the market: on the days a rule fires its coins
earn about what the day's average member earns (source note 146), and it fires on 10-100
contracts at once. On the same days, the rule's coins (equal weights) are compared with
BTCUSDT, ETHUSDT and the day's top-10 by turnover (equal weights), over discovery and
validation (the holdout is never read), at the engine's event costs.

Protocol, fixed before any result was seen (2026-12-03):
- per trade day (a day the rule fires): mean and median net of the instrument's positions
  and the hit rate of that day net; per position: MAE p10 (isolated margin: the leverage it
  survives) and median MFE; per day with a book for every leg: the depth within 1 % of the
  thinnest leg and the size of the whole equal-weight position at 10 bps on every leg;
- not worse in return: the instrument's day net beats 0.8 x the rule coins' day net on the
  same days, one-sided p < 0.05 / 3 (block bootstrap by day, blocks of max(7, horizon) days;
  Bonferroni over the three instruments of a rule);
- and better: a higher MAE p10 or a larger size at 10 bps;
- of the instruments that qualify, the highest mean day net is traded; none: the coins.
Each comparison is a hypothesis on the same history: three per rule go into the ledger
(instrument:<hash>:<instrument>). A rule is decided once (append-only
data/signals/candidates/instruments.jsonl), and the candidates' log offers the instrument
from the next decision day (signals/candidates.py). Gate 6 then follows the instrument: its
posterior is the instrument's validation on the family prior of the same instrument on the
days of every gate-3 rule (the engine's empirical Bayes).

Run from repo root (the pipeline must not be writing the warehouse):
    python -m research.instruments
The engine runs it for the rules it registers.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd

from research import engine, grammar, ledger, stats
from research.grammar import Rule
from signals import candidates
from signals.candidates import INSTRUMENTS, RULE_COINS

MARGIN = 0.20  # not worse: the day net beats (1 - MARGIN) x the coins'
ALPHA = 0.05  # one-sided, Bonferroni over the instruments of a rule
PROTOCOL = {
    "margin": MARGIN,
    "alpha": ALPHA,
    "instruments": list(INSTRUMENTS),
    "top_n": candidates.TOP_N,
    "slippage_limit_bps": candidates.SLIPPAGE_LIMIT_BPS,
}


def positions(frame: engine.Frame, rule: Rule, instrument: str) -> np.ndarray:
    """Rows of the positions taken: the rule's members, or the instrument's members on the
    days the rule fires; only rows with a label."""
    net = frame.net[(rule.side, rule.horizon)]
    valid = ~np.isnan(net)
    hit = frame.mask(rule.conditions) & valid
    if instrument == RULE_COINS:
        return hit
    on_days = np.isin(frame.day, np.unique(frame.day[hit]))
    symbols = frame.panel["symbol"].to_numpy()
    return (
        on_days & valid & candidates.instrument_rows(symbols, frame.x("turnover_rank"), instrument)
    )


def day_net(frame: engine.Frame, rows: np.ndarray, net: np.ndarray) -> np.ndarray:
    """Mean net of the positions of each day (equal weights); NaN on days without any."""
    sums = np.bincount(frame.day[rows], weights=net[rows], minlength=frame.n_days)
    counts = np.bincount(frame.day[rows], minlength=frame.n_days)
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(counts > 0, sums / np.maximum(counts, 1), np.nan)


def _median(values: np.ndarray) -> float | None:
    return float(np.median(values)) if len(values) else None


def profile(frame: engine.Frame, rows: np.ndarray, column: tuple[str, int]) -> dict:
    """What a trader of these positions would have seen (see the protocol)."""
    net, mae, mfe = frame.net[column], frame.mae[column], frame.mfe[column]
    daily = day_net(frame, rows, net)
    on = ~np.isnan(daily)
    depth = frame.x("depth_side_1pct")
    legs = np.bincount(frame.day[rows], minlength=frame.n_days)
    booked = rows & (depth > 0)
    thinnest = np.full(frame.n_days, np.inf)
    np.minimum.at(thinnest, frame.day[booked], depth[booked])
    full_book = on & (np.bincount(frame.day[booked], minlength=frame.n_days) == legs)
    thinnest_leg = thinnest[full_book]
    size = legs[full_book] * thinnest_leg * candidates.SLIPPAGE_LIMIT_BPS
    size = size / candidates.DEPTH_SLIPPAGE_BPS
    mae_p10 = float(np.quantile(mae[rows], 0.10)) if rows.any() else float("nan")
    return {
        "events": int(rows.sum()),
        "days": int(on.sum()),
        "mean_net": float(np.mean(daily[on])) if on.any() else None,
        "median_net": _median(daily[on]),
        "hit_rate": float((daily[on] > 0).mean()) if on.any() else None,
        "mean_excess": float(np.nanmean(net[rows] - frame.base(column)[rows]))
        if rows.any()
        else None,
        "mae_p10": mae_p10 if rows.any() else None,
        "leverage": candidates.leverage(mae_p10) if rows.any() else None,
        "mfe_median": float(np.nanmedian(mfe[rows])) if rows.any() else None,
        "book_days": int(full_book.sum()),
        "depth_median": _median(thinnest_leg),
        "size_median": _median(size),
    }


def compare(frame: engine.Frame, rule: Rule, boot: engine.Bootstrap) -> tuple[str, dict]:
    """The instrument to trade the rule through and the table of all four (the protocol)."""
    column = (rule.side, rule.horizon)
    net = frame.net[column]
    coin_rows = positions(frame, rule, RULE_COINS)
    coins = day_net(frame, coin_rows, net)
    table = {RULE_COINS: profile(frame, coin_rows, column)}
    index = boot.index(max(7, rule.horizon))
    for name in INSTRUMENTS:
        rows = positions(frame, rule, name)
        daily = day_net(frame, rows, net)
        paired = ~np.isnan(daily) & ~np.isnan(coins)
        p = 1.0
        if paired.any():
            x = np.where(paired, daily - (1 - MARGIN) * coins, 0.0)
            mean, boot_means = stats.block_bootstrap_sums(x, paired.astype(float), index)
            se = float(np.std(boot_means, ddof=1))
            p = 0.5 * math.erfc(mean / se / math.sqrt(2)) if se > 0 else float(mean <= 0)
        row = profile(frame, rows, column)
        coins_row = table[RULE_COINS]
        not_worse = p < ALPHA / len(INSTRUMENTS)
        safer = (row["mae_p10"] or -1.0) > (coins_row["mae_p10"] or -1.0)
        deeper = (row["size_median"] or 0.0) > (coins_row["size_median"] or 0.0)
        table[name] = {
            **row,
            "mean_diff": float(np.mean((daily - coins)[paired])) if paired.any() else None,
            "p_worse": p,
            "not_worse": not_worse,
            "safer": safer,
            "deeper": deeper,
            "qualifies": bool(not_worse and (safer or deeper)),
        }
    qualified = [n for n in INSTRUMENTS if table[n]["qualifies"]]
    choice = max(qualified, key=lambda n: table[n]["mean_net"]) if qualified else RULE_COINS
    return choice, table


def instrument_prior(
    val: engine.Frame, family: list[Rule], instrument: str, boot: engine.Bootstrap
) -> dict | None:
    """The engine's family prior, of the instrument on the days of every gate-3 rule."""
    records, hits = [], []
    for rule in family:
        net = val.net[(rule.side, rule.horizon)]
        rows = positions(val, rule, instrument)
        record = engine.validation_of(val, rows, net, rule.horizon, boot)
        if record["val_mean"] is not None:
            records.append(record)
            hits.append(engine.hits_of(val, rows, net))
    return engine.family_prior(records, hits) if len(records) >= 2 else None


def _json(value: object) -> object:
    if isinstance(value, dict):
        return {k: _json(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [_json(v) for v in value]
    if isinstance(value, bool | np.bool_):
        return bool(value)
    return engine._clean(value)


def decide(
    panel: pd.DataFrame,
    registry: list[dict],
    family: list[Rule],
    day: date,
    run_id: str,
    s: engine.Settings | None = None,
) -> list[dict]:
    """A decision per registration: the instrument, the comparison, and for an instrument
    its history (the whole period) and posterior (validation on the instrument's family)."""
    if not registry:
        return []
    s = s or engine.Settings()
    rules = [Rule.from_definition(r["definition"]) for r in registry]
    _, val, full = engine.frames(panel, [*family, *rules], s)
    boot_full = engine.Bootstrap(full.n_days, s.samples, s.seed)
    boot_val = engine.Bootstrap(val.n_days, s.samples, s.seed)
    priors: dict[str, dict | None] = {}
    decisions = []
    for registration, rule in zip(registry, rules, strict=True):
        choice, table = compare(full, rule, boot_full)
        posterior = validation = None
        if choice != RULE_COINS:
            if choice not in priors:
                priors[choice] = instrument_prior(val, family, choice, boot_val)
            net = val.net[(rule.side, rule.horizon)]
            rows = positions(val, rule, choice)
            validation = engine.validation_of(val, rows, net, rule.horizon, boot_val)
            prior = priors[choice]
            if prior is None or validation["val_mean"] is None:
                choice, validation = RULE_COINS, None  # nothing to score the instrument on
            else:
                posterior = engine.posterior(validation, engine.hits_of(val, rows, net), prior)
        decision = {
            "hash": registration["hash"],
            "text": registration["text"],
            "instrument": choice,
            "decided_on": day.isoformat(),
            "run_id": run_id,
            "protocol": PROTOCOL,
            "comparison": table,
            "history": table[choice] if choice != RULE_COINS else None,
            "validation": validation,
            "family_prior": priors.get(choice) if choice != RULE_COINS else None,
            "posterior": posterior,
        }
        decisions.append(cast(dict, _json(decision)))
    return decisions


def record(
    decisions: list[dict], path: Path, run_id: str, ledger_path: Path = ledger.LEDGER
) -> None:
    """Ledger first (three comparisons per rule), then the append-only decisions."""
    tested = ledger.tested(ledger_path)
    names = [f"instrument:{d['hash']}:{name}" for d in decisions for name in INSTRUMENTS]
    ledger.record([n for n in names if n not in tested], "instrument", run_id, ledger_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as out:
        for decision in decisions:
            out.write(json.dumps(decision, sort_keys=True) + "\n")


def run(
    panel: pd.DataFrame,
    candidates_dir: Path,
    results: dict[str, dict],
    day: date,
    run_id: str,
    ledger_path: Path = ledger.LEDGER,
    s: engine.Settings | None = None,
) -> list[dict]:
    """Decide and record every registered rule not decided yet; the new decisions."""
    path = candidates_dir / candidates.INSTRUMENTS_FILE
    decided = candidates.read_instruments(path)
    registry = candidates.read_registry(candidates_dir / "registry.jsonl")
    # A hedged rule has its instrument (the coins with the BTCUSDT hedge); the instruments'
    # family priors are of the unhedged gate-3 rules.
    pending = [
        r
        for r in registry
        if r["hash"] not in decided and r["definition"]["side"] not in grammar.HEDGED_SIDES
    ]
    family = [r for r in engine.gate3_family(results) if not r.hedged]
    decisions = decide(panel, pending, family, day, run_id, s)
    if decisions:
        record(decisions, path, run_id, ledger_path)
    return decisions


def describe(decision: dict) -> str:
    def cell(name: str) -> str:
        r = decision["comparison"][name]
        size = candidates.money(r["size_median"]) if r["size_median"] else "n/a"
        flags = "".join(
            flag
            for flag, on in (
                ("=", r.get("not_worse")),
                ("s", r.get("safer")),
                ("d", r.get("deeper")),
            )
            if on
        )
        return (
            f"  {name:6} days {r['days']:4} mean {candidates.pct(r['mean_net'])} median "
            f"{candidates.pct(r['median_net'])} hit {candidates.pct(r['hit_rate'], '.0%')} "
            f"MAE p10 {candidates.pct(r['mae_p10'], '.0%')} ({r['leverage']}x) MFE "
            f"{candidates.pct(r['mfe_median'], '+.0%')} size@10bps {size}"
            + (f" p_worse {r['p_worse']:.4f} [{flags}]" if name != RULE_COINS else "")
        )

    head = f"{decision['text']}: trade {decision['instrument']}"
    return "\n".join([head, *(cell(n) for n in (RULE_COINS, *INSTRUMENTS))])


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Instruments for the candidates' rules.")
    parser.add_argument(
        "--warehouse", type=Path, default=engine.PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
    )
    parser.add_argument("--candidates-dir", type=Path, default=candidates.CANDIDATES_DIR)
    args = parser.parse_args(argv)
    path = args.candidates_dir / candidates.INSTRUMENTS_FILE
    registry = candidates.read_registry(args.candidates_dir / "registry.jsonl")
    if all(r["hash"] in candidates.read_instruments(path) for r in registry):
        print("every registered rule has its instrument")
        return 0
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    panel = engine.read_panel(args.warehouse)
    decisions = run(
        panel, args.candidates_dir, engine.read_results(), datetime.now(UTC).date(), run_id
    )
    for decision in decisions:
        print(describe(decision))
    print(f"decided: {len(decisions)} -> {path}; hypotheses in the ledger: {len(ledger.tested())}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
