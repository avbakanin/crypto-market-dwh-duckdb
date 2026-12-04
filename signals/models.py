"""Frozen models of the forward test: trained once per block, written once, never replaced.

A model file (data/signals/models/<model_key>_<block start>.json) holds both sides'
boosters (LightGBM text format) and the train fold's market-feature statistics, as
research.strategies.regression fits them; every logged decision carries the file's
SHA-256. The fit is the research's: the same features, targets (clipped net per side),
parameters and rounds, on every member-day whose label exits before the block's cut.

Since the block of 2027-01-01 the training rows are kept too, written once before the
model: <model_key>_<block start>_train.parquet (the design's columns and both labels), its
SHA-256 in the model file as train_panel_sha256. The model is fitted from that file as read
back, so `python -m signals.models --verify <block>` refits it and must reproduce the model
file byte for byte. A rebuilt warehouse cannot do that (note 156): dbt's window statistics
move by ~1e-15 and break exact rank ties, and API metrics are replaced by the archive.
lgbm_h14_2026-11-29.json predates this and has no panel.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, cast

import numpy as np
import pandas as pd

from research import config, strategies
from signals import registry

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SIDES = (("long", "nl"), ("short", "ns"))


class ModelError(RuntimeError):
    """A model cannot be trained or trusted; no decision is made with it."""


@dataclass(frozen=True)
class FrozenModel:
    key: str
    block: date
    sha256: str
    boosters: dict[str, Any]  # side -> lightgbm.Booster
    stats: dict[str, pd.DataFrame]  # side -> mean / std of the market features

    def score(self, panel: pd.DataFrame) -> pd.DataFrame:
        """Candidates (decision_date, symbol, side, score) of the panel's rows."""
        out = []
        for side, _ in SIDES:
            x, _ = strategies.design(panel, self.stats[side], keep_missing=True)
            names = self.boosters[side].feature_name()
            if list(x.columns) != list(names):
                raise ModelError(f"design columns differ from the model's ({side})")
            out.append(
                pd.DataFrame(
                    {
                        "decision_date": panel["decision_date"].to_numpy(),
                        "symbol": panel["symbol"].to_numpy(),
                        "side": side,
                        "score": self.boosters[side].predict(x),
                    }
                )
            )
        return pd.concat(out, ignore_index=True)


def model_path(models_dir: Path, key: str, block: date) -> Path:
    return models_dir / f"{key}_{block.isoformat()}.json"


def panel_path(models_dir: Path, key: str, block: date) -> Path:
    return models_dir / f"{key}_{block.isoformat()}_train.parquet"


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def panel_columns(h: int) -> list[str]:
    """What a fit reads: the day (training window), the coin, the design's inputs, labels."""
    return [
        "decision_date",
        "symbol",
        *strategies.RANKS,
        *config.MARKET_FEATURES,
        f"nl_{h}",
        f"ns_{h}",
    ]


def train_panel(panel: pd.DataFrame, version: registry.ForwardVersion, block: date) -> pd.DataFrame:
    """The rows a block's model is fitted on, with only the columns the fit reads."""
    if version.research.family != "lgbm":
        raise ModelError(f"only lgbm models are frozen, not {version.research.family}")
    h = version.horizon
    rows = training_rows(panel, h, registry.train_cut(block))
    return cast(pd.DataFrame, rows[panel_columns(h)]).reset_index(drop=True)


def panel_bytes(rows: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    rows.to_parquet(buffer, index=False, compression="zstd")
    return buffer.getvalue()


def read_panel(path: Path) -> pd.DataFrame:
    return pd.read_parquet(path)


def training_rows(panel: pd.DataFrame, h: int, cut: date) -> pd.DataFrame:
    """Member-days whose h-day label exits before `cut`; refused when the newest of those
    days lacks labels (the archive is late)."""
    exit_day = panel["decision_date"] + pd.Timedelta(days=h)
    rows = panel.loc[exit_day < pd.Timestamp(cut)]
    if rows.empty:
        raise ModelError(f"no training rows before {cut}")
    newest = rows["decision_date"].max()
    labelled = rows.loc[rows["decision_date"] == newest, f"nl_{h}"].notna().sum()
    if labelled < registry.MIN_LABELLED_MEMBERS:
        raise ModelError(
            f"{newest.date()} has labels for {labelled} members (h={h}), "
            f"fewer than {registry.MIN_LABELLED_MEMBERS}: the labels are late"
        )
    return rows


def train(panel: pd.DataFrame, version: registry.ForwardVersion, block: date) -> dict:
    """The model document of a block: boosters and statistics per side."""
    return fit(train_panel(panel, version, block), version, block)


def fit(rows: pd.DataFrame, version: registry.ForwardVersion, block: date) -> dict:
    """The model document fitted on a block's training rows (train_panel)."""
    import lightgbm

    h = version.horizon
    cut = registry.train_cut(block)
    sides: dict[str, Any] = {}
    for side, prefix in SIDES:
        labelled = rows.loc[rows[f"{prefix}_{h}"].notna()]
        x, stats = strategies.design(labelled, None, keep_missing=True)
        booster = lightgbm.train(
            dict(config.LGBM_PARAMS),
            lightgbm.Dataset(x, label=strategies.clipped(labelled[f"{prefix}_{h}"])),
            config.LGBM_ROUNDS,
        )
        sides[side] = {
            "rows": len(labelled),
            "stats": {
                "mean": stats["mean"].astype(float).to_dict(),
                "std": stats["std"].astype(float).to_dict(),
            },
            "booster": booster.model_to_string(),
        }
    return {
        "model_key": version.model_key,
        "block_start": block.isoformat(),
        "train_cut": cut.isoformat(),
        "first_train_decision": str(rows["decision_date"].min().date()),
        "last_train_decision": str(rows["decision_date"].max().date()),
        "features": [*strategies.RANKS, *config.MARKET_FEATURES],
        "lightgbm": lightgbm.__version__,
        "sides": sides,
    }


def document_bytes(document: dict) -> bytes:
    return (json.dumps(document, indent=1, sort_keys=True) + "\n").encode()


def write_once(path: Path, document: dict) -> str:
    """Write the model file unless it exists (then it is kept as it is); its SHA-256."""
    if not path.exists():
        create_once(path, document_bytes(document))
    return sha256_file(path)


def fit_from_panel(path: Path, version: registry.ForwardVersion, block: date) -> dict:
    """The model document fitted on a saved training panel, its SHA-256 recorded."""
    document = fit(read_panel(path), version, block)
    document["train_panel_sha256"] = sha256_file(path)
    return document


def create_once(path: Path, body: bytes) -> None:
    """Write a new file whole or not at all: a temporary file renamed into place. Refused
    when the file exists (one writer: the pipeline runs one task at a time)."""
    if path.exists():
        raise FileExistsError(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_bytes(body)
    try:
        os.rename(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def load(path: Path) -> FrozenModel:
    import lightgbm

    document = json.loads(path.read_text(encoding="utf-8"))
    boosters, stats = {}, {}
    for side, _ in SIDES:
        part = document["sides"][side]
        boosters[side] = lightgbm.Booster(model_str=part["booster"])
        # The file's keys are sorted; the research's order matters: DataFrame - Series
        # with another label order sorts the columns, and the booster reads by position.
        stats[side] = pd.DataFrame(part["stats"]).astype(float).reindex(config.MARKET_FEATURES)
        expected = [*strategies.RANKS, *config.MARKET_FEATURES]
        if list(boosters[side].feature_name()) != expected:
            raise ModelError(f"{path.name}: features differ from the research's")
    return FrozenModel(
        key=document["model_key"],
        block=date.fromisoformat(document["block_start"]),
        sha256=sha256_file(path),
        boosters=boosters,
        stats=stats,
    )


def ensure(
    models_dir: Path,
    version: registry.ForwardVersion,
    block: date,
    panel_loader,
) -> FrozenModel:
    """The block's model: loaded when its file exists, else trained and written once. The
    training rows are written first (panel_loader() gives the labelled panel) and the model
    is fitted from them as read back; a panel left by a run that stopped before the model
    is used as it is."""
    path = model_path(models_dir, version.model_key, block)
    if not path.exists():
        rows_path = panel_path(models_dir, version.model_key, block)
        if not rows_path.exists():
            create_once(rows_path, panel_bytes(train_panel(panel_loader(), version, block)))
        write_once(path, fit_from_panel(rows_path, version, block))
    model = load(path)
    if not np.isfinite(model.stats["long"].to_numpy()).all():
        raise ModelError(f"{path.name}: statistics are not finite")
    return model


def verify(models_dir: Path, version: registry.ForwardVersion, block: date) -> list[str]:
    """Problems found refitting a block's model from its saved panel; none when the refit
    reproduces the model file byte for byte."""
    path = model_path(models_dir, version.model_key, block)
    rows_path = panel_path(models_dir, version.model_key, block)
    if not path.exists():
        return [f"{path.name}: no model file"]
    if not rows_path.exists():
        return [f"{rows_path.name}: no training panel (blocks before 2027-01-01 have none)"]
    import lightgbm

    document = json.loads(path.read_bytes())
    problems = []
    if document.get("train_panel_sha256") != sha256_file(rows_path):
        problems.append(f"{rows_path.name}: SHA-256 differs from the model's train_panel_sha256")
    if document.get("lightgbm") != lightgbm.__version__:
        problems.append(
            f"lightgbm {lightgbm.__version__} here, {document.get('lightgbm')} in {path.name}: "
            "run the check in the pipeline's image"
        )
    refit = hashlib.sha256(document_bytes(fit_from_panel(rows_path, version, block))).hexdigest()
    if refit != sha256_file(path):
        problems.append(f"{path.name}: the refit from the panel differs (sha256 {refit})")
    return problems


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check a frozen model against its panel.")
    parser.add_argument("--verify", type=date.fromisoformat, required=True, metavar="BLOCK")
    parser.add_argument(
        "--models-dir", type=Path, default=PROJECT_ROOT / "data" / "signals" / "models"
    )
    args = parser.parse_args(argv)
    seen, failed = set(), False
    for version in registry.VERSIONS:
        if version.model_key in seen:
            continue
        seen.add(version.model_key)
        problems = verify(args.models_dir, version, args.verify)
        name = model_path(args.models_dir, version.model_key, args.verify).name
        print(f"{name}: " + ("reproduced from its panel" if not problems else "FAILED"))
        for problem in problems:
            print(f"  {problem}")
        failed = failed or bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
