"""Inference on trade returns: block bootstrap over days, Holm and Benjamini-Hochberg,
permutations within groups (placebos)."""

from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd


def as_date(value: object) -> date:
    """A date from a date, datetime, Timestamp or ISO string."""
    return date.fromisoformat(str(value)[:10])


def daily_series(trades: pd.DataFrame, value: str, start: date, end: date) -> list[list[float]]:
    """Per calendar day of [start, end): the list of trade values decided that day."""
    by_day: dict[date, list[float]] = {}
    for day, v in zip(trades["decision_date"], trades[value], strict=True):
        by_day.setdefault(as_date(day), []).append(float(v))
    n = (end - start).days
    return [by_day.get(start + timedelta(days=i), []) for i in range(n)]


def bootstrap_index(n: int, block: int, samples: int, seed: int) -> np.ndarray:
    """Day indices of `samples` circular block-bootstrap resamples of n days (samples x n)."""
    block = max(1, min(block, n))
    rng = np.random.default_rng(seed)
    blocks_needed = int(np.ceil(n / block))
    starts = rng.integers(0, n, size=(samples, blocks_needed))
    offsets = np.arange(block)
    return ((starts[:, :, None] + offsets[None, None, :]) % n).reshape(samples, -1)[:, :n]


def block_bootstrap_sums(
    sums: np.ndarray, counts: np.ndarray, index: np.ndarray
) -> tuple[float, np.ndarray]:
    """Mean of all trade values from per-day sums and counts, and the resampled means of the
    day resamples in `index` (bootstrap_index)."""
    total = counts.sum()
    if total == 0:
        return float("nan"), np.full(len(index), np.nan)
    boot_counts = counts[index].sum(axis=1)
    boot_means = np.where(boot_counts > 0, sums[index].sum(axis=1) / np.maximum(boot_counts, 1), 0)
    return float(sums.sum() / total), boot_means


def block_bootstrap_mean(
    per_day: list[list[float]], block: int, samples: int, seed: int
) -> tuple[float, float, float, float]:
    """Mean of all trade values, its 95 % percentile interval and a one-sided p-value of
    mean <= 0, by a circular block bootstrap over days (blocks of `block` days keep the
    dependence of overlapping holding periods and of market regimes within a block).
    p = share of resampled means, centred on the sample mean, at or above the mean."""
    sums = np.array([sum(v) for v in per_day], dtype=float)
    counts = np.array([len(v) for v in per_day], dtype=float)
    if counts.sum() == 0:
        return float("nan"), float("nan"), float("nan"), float("nan")
    mean, boot_means = block_bootstrap_sums(
        sums, counts, bootstrap_index(len(per_day), block, samples, seed)
    )
    low, high = np.percentile(boot_means, [2.5, 97.5])
    p = float(np.mean(boot_means - mean >= mean))
    return mean, float(low), float(high), p


def benjamini_hochberg(p_values: list[float]) -> list[float]:
    """Benjamini-Hochberg adjusted p-values (false discovery rate), same order; NaN stays NaN
    and is not counted in the family."""
    p = np.array(p_values, dtype=float)
    valid = ~np.isnan(p)
    adjusted = np.full_like(p, np.nan)
    m = int(valid.sum())
    if m == 0:
        return adjusted.tolist()
    order = np.argsort(p[valid])
    ranked = p[valid][order] * m / np.arange(1, m + 1)
    ranked = np.minimum(1.0, np.minimum.accumulate(ranked[::-1])[::-1])
    result = np.empty(m)
    result[order] = ranked
    adjusted[valid] = result
    return adjusted.tolist()


def permutation_within(
    groups: np.ndarray, rng: np.random.Generator, slots: np.ndarray | None = None
) -> np.ndarray:
    """A random permutation of row positions that moves rows only within their group:
    row i takes the values of row perm[i], and groups[perm[i]] == groups[i]. `groups` are
    non-negative integer codes; `slots` (argsort(groups, kind="stable")) may be passed in
    when drawing many permutations of the same groups."""
    if slots is None:
        slots = np.argsort(groups, kind="stable")
    shuffled = np.argsort(groups + rng.random(len(groups)))
    perm = np.empty(len(groups), dtype=np.int64)
    perm[slots] = shuffled
    return perm


def holm(p_values: list[float]) -> list[float]:
    """Holm-adjusted p-values (family-wise error), same order as given; NaN stays NaN."""
    p = np.array(p_values, dtype=float)
    valid = ~np.isnan(p)
    adjusted = np.full_like(p, np.nan)
    order = np.argsort(p[valid])
    values = p[valid][order]
    m = len(values)
    running = 0.0
    out = np.empty(m)
    for i, value in enumerate(values):
        running = max(running, (m - i) * value)
        out[i] = min(1.0, running)
    result = np.empty(m)
    result[order] = out
    adjusted[valid] = result
    return adjusted.tolist()
