"""Power of the btc_v2 candidates before their run (docs/btc_track.md, "Grammar btc_v2").

Run from repo root (reads the discovery period only):
    python -m research.btc_power [--out docs/btc_v2_power.csv]

For each candidate, from discovery decisions (2016-01-01 .. 2021-12-31) and labels exiting
before 2022-01-01 only - no feature or label of validation or holdout is read:
- events and mean net per trade in discovery, the fire rate over the decisions where the
  rule's features exist;
- the expected validation events: the fire rate times the validation decisions (1 277 days,
  2022-01-01 .. 2025-06-30, less the horizon blanked at its end; every feature exists
  there);
- the standard error of the validation mean: gate 3's own day-block bootstrap on the
  discovery fires, scaled by sqrt(discovery events / expected validation events);
- the minimum detectable effect at 80 % power for one-sided Benjamini-Hochberg in the
  family `btc:`, worst case (one true rule among m: the threshold is alpha / m), with m =
  btc_v1's records at gate 3 + every btc_v2 candidate;
- power if validation repeats the discovery mean; for the record also with btc_v2 as its
  own family (m = the candidates only), which is not the criterion.
A candidate is detectable when its discovery mean net > 0, its expected validation events
>= MIN_VALIDATION_EVENTS and power >= 80 % (the discovery mean >= the MDE). Generous on
purpose: the discovery mean of a selected rule overstates what follows (winner's curse),
so a candidate that fails here cannot pass gate 3 except by chance.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from statistics import NormalDist

import numpy as np
import pandas as pd

from research import btc_engine as be
from research import btc_grammar as g1
from research import btc_grammar_v2 as g2
from research import engine

DISCOVERY_START = be.SETTINGS.discovery_start
VALIDATION_START = be.SETTINGS.validation_start
VALIDATION_DAYS = (be.SETTINGS.end - VALIDATION_START).days  # 1 277
ALPHA = 0.05
POWER = 0.80
MIN_VALIDATION_EVENTS = 30
V1_RUN = "20261205T195615Z"  # btc_v1's only run: its BH family size


def v1_family_size(engine_dir: Path = be.ENGINE_DIR) -> int:
    manifest = json.loads((engine_dir / V1_RUN / "manifest.json").read_text(encoding="utf-8"))
    return int(manifest["funnel"]["bh_family"])


def daily_columns() -> tuple[str, ...]:
    """Daily features a btc_v1 or btc_v2 rule or the placebo reads."""
    return tuple(
        dict.fromkeys((g1.PLACEBO_REGIME, *g1.REGIMES["1d"], *g1.FEATURES["1d"], *g2.features()))
    )


def read_daily_panel(con, end: date, horizons: Sequence[int]) -> pd.DataFrame:
    """Daily decisions before `end` with the btc_v1 and btc_v2 features, flags and wide
    labels of the horizons (days); labels exiting on or after `end` are not read."""
    cut = end.isoformat()
    select = ", ".join(f"{c}::double as {c}" for c in daily_columns())
    features = con.execute(
        f"select decision_date, {select} from staging.int_btc__features_daily "
        f"where decision_date < '{cut}'"
    ).df()
    hours = ", ".join(str(h * 24) for h in horizons)
    labels = con.execute(
        "select decision_date, horizon_hours, exit_time, "
        + ", ".join(f"{column}::double as {name}" for name, column in be.LABELS.items())
        + " from marts.fct_btc_forward_returns where cadence = '1d' "
        f"and horizon_hours in ({hours}) and exit_time < '{cut}'"
    ).df()
    return g2.add_flags(be.wide_panel(features, labels, "1d"))


def rule_inputs(rule: g2.BtcRuleV2) -> list[str]:
    out: list[str] = []
    for c in rule.conditions:
        out += list(g2.FLAG_INPUTS) if isinstance(c, g2.Flag) else [c.feature]
    return out


def power_table(
    panel: pd.DataFrame,
    candidates: Sequence[g2.Candidate],
    family_size: int,
    s: engine.Settings = be.SETTINGS,
) -> pd.DataFrame:
    """One row per candidate (see the module docstring); `panel` ends at VALIDATION_START."""
    rules = [c.rule for c in candidates]
    features = sorted({c.feature for r in rules for c in r.conditions if not c.is_filter})
    horizons = sorted({r.horizon for r in rules})
    th = be.discovery_thresholds(panel, features, s.discovery_start, s.validation_start)
    disc = be.BtcFrame(panel, th, s.discovery_start, s.validation_start, horizons)
    boot = engine.Bootstrap(disc.n_days, s.samples, s.seed)
    z = NormalDist().inv_cdf
    z_crit = z(1 - ALPHA / family_size)
    z_own = z(1 - ALPHA / len(candidates))
    rows = []
    for cand in candidates:
        rule = cand.rule
        net = disc.net[(rule.side, rule.horizon)]
        hit = disc.mask(rule.conditions) & ~np.isnan(net)
        inputs = rule_inputs(rule)
        present = disc.panel[inputs].notna().all(axis=1).to_numpy() & ~np.isnan(net)
        events, available = int(hit.sum()), int(present.sum())
        stats = be.engine.validation_of(disc, hit, net, be.horizon_days(rule), boot)
        mean = stats["val_mean"]
        se_disc = (
            (stats["val_ci_high"] - stats["val_ci_low"]) / (2 * z(0.975)) if events else math.nan
        )
        expected = events / available * (VALIDATION_DAYS - rule.horizon) if available else 0.0
        se_val = se_disc * math.sqrt(events / expected) if events and expected else math.nan
        mde = (z_crit + z(POWER)) * se_val
        ratio = mean / se_val if mean is not None and se_val else -math.inf
        power = NormalDist().cdf(ratio - z_crit) if math.isfinite(ratio) else 0.0
        power_own = NormalDist().cdf(ratio - z_own) if math.isfinite(ratio) else 0.0
        detectable = bool(
            mean is not None and mean > 0 and expected >= MIN_VALIDATION_EVENTS and power >= POWER
        )
        rows.append(
            {
                "hash": rule.hash,
                "group": cand.group,
                "text": rule.text,
                "logic": cand.logic,
                "side": rule.side,
                "horizon": rule.horizon,
                "disc_available": available,
                "disc_events": events,
                "disc_mean": mean,
                "se_disc": se_disc,
                "val_expected_events": expected,
                "se_val": se_val,
                "mde": mde,
                "power": power,
                "power_own_family": power_own,
                "detectable": detectable,
                "reason": (
                    None
                    if detectable
                    else "mean <= 0"
                    if mean is None or mean <= 0
                    else "events"
                    if expected < MIN_VALIDATION_EVENTS
                    else "power"
                ),
            }
        )
    out = pd.DataFrame(rows)
    out.attrs |= {"family_size": family_size, "z_crit": z_crit}
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Power of the btc_v2 candidates.")
    parser.add_argument(
        "--warehouse", type=Path, default=be.PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
    )
    parser.add_argument("--out", type=Path, default=be.PROJECT_ROOT / "docs" / "btc_v2_power.csv")
    args = parser.parse_args(argv)
    horizons = sorted({c.rule.horizon for c in g2.CANDIDATES})
    with engine.connect(args.warehouse) as con:
        panel = read_daily_panel(con, VALIDATION_START, horizons)
    family = v1_family_size() + len(g2.CANDIDATES)
    table = power_table(panel, g2.CANDIDATES, family)
    table.to_csv(args.out, index=False, float_format="%.6g", lineterminator="\n")
    pd.set_option("display.width", 250)
    print(f"family m = {family}, z_crit = {table.attrs['z_crit']:.3f}")
    print(
        table[
            ["text", "disc_events", "disc_mean", "val_expected_events", "mde", "power"]
            + ["power_own_family"]
        ]
        .round(4)
        .to_string()
    )
    detectable = int(table["detectable"].to_numpy().sum())
    print(f"detectable: {detectable} of {len(table)}; written {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
