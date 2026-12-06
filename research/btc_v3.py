"""Grammar btc_v3: BTC rules tested on forward data only (docs/btc_track.md, pre-registered
2026-12-06 before its first decision).

btc_v1 found no survivor and btc_v2 no rule with the power to be tested on one series with
3.5 years of validation. btc_v3 reads no history at all: its two rules use the forced orders
of BTCUSDT (the liquidation collector, from 2026-11-28), of which no history exists, and
are judged on the decisions logged after registration in data/signals/btc/journal.jsonl
(the BTC message writes the inputs as they were at the decision). Nothing here reads a
label before the registration, the holdout, or btc_v1 / btc_v2's results.

- Feature: the USD notional of BTCUSDT liquidations of one side in the 3 hours before the
  decision T, against the median of that side's 3-hour windows over the 30 days before
  (empty windows count as 0). It exists once 14 days are collected and the collector's
  data reaches T - 30 minutes; otherwise no rule fires.
- liq_flush_long: long liquidations >= 10 x their median -> long 24 h (forced selling is
  done, the price snaps back).
- liq_squeeze_short: short liquidations >= 10 x their median -> short 24 h (forced buying
  is done, the price falls back).
- Outcome: net_return_<side> of the 3-hour decision's 24-hour label (fct_btc_forward_returns,
  costs and funding as built). Overlapping fires count once: after a counted fire the next
  is counted from its exit (T + 24 h).
- Decision, once per rule, on its first N_DECIDE closed counted fires and never moved:
  passed if their mean net is > 0 with a one-sided t-test p < ALPHA (Bonferroni over the
  two rules); else failed. A rule without N_DECIDE closed fires by DEADLINE has no power
  and is closed. A passed rule becomes a BTC CANDIDATE only by the owner's decision.
- Power, stated now: a 24-hour BTC trade's sd is ~3.5 %, so 30 fires detect a mean of
  ~1.8 % per trade at 80 % power (z 1.96 + 0.84): only a large effect can pass.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd

GRAMMAR = "btc_v3"
REGISTERED_AT = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)  # decisions from here count
DEADLINE = date(2027, 12, 6)
MULTIPLE = 10.0
WINDOW = timedelta(hours=3)
BASELINE = timedelta(days=30)
MIN_COLLECTED = timedelta(days=14)
MAX_DATA_LAG = timedelta(minutes=30)
HORIZON_HOURS = 24
N_DECIDE = 30
ALPHA = 0.025


@dataclass(frozen=True)
class Rule:
    name: str
    side: str  # long / short: the position
    liquidated: str  # long / short: whose positions were liquidated
    text: str


RULES = (
    Rule("liq_flush_long", "long", "long", "long liquidations 3 h >= 10x median -> long 24 h"),
    Rule(
        "liq_squeeze_short", "short", "short", "short liquidations 3 h >= 10x median -> short 24 h"
    ),
)


def liquidation_state(
    events: pd.DataFrame,
    decision: datetime,
    collected_from: datetime | None,
    data_to: datetime | None,
) -> dict[str, Any]:
    """The rules' inputs at decision time T from BTCUSDT's forced orders (columns trade_time,
    liquidated_side, notional_usdt; only rows before T are read)."""
    state: dict[str, Any] = {
        "collected_from": None if collected_from is None else collected_from.isoformat(),
        "data_to": None if data_to is None else data_to.isoformat(),
    }
    ready = (
        collected_from is not None
        and data_to is not None
        and decision - collected_from >= MIN_COLLECTED
        and decision - data_to <= MAX_DATA_LAG
    )
    state["ready"] = bool(ready)
    if len(events):
        aware = pd.DatetimeIndex(pd.to_datetime(events["trade_time"], utc=True))
        times = aware.tz_convert(None).to_numpy(dtype="datetime64[ns]")
        sides = events["liquidated_side"].to_numpy()
        notional = events["notional_usdt"].to_numpy(dtype=float)
    else:
        times, sides, notional = np.array([], "datetime64[ns]"), np.array([]), np.array([])

    def total(side: str, start: datetime, end: datetime) -> float:
        lo = np.datetime64(start.astimezone(UTC).replace(tzinfo=None), "ns")
        hi = np.datetime64(end.astimezone(UTC).replace(tzinfo=None), "ns")
        mask = (sides == side) & (times >= lo) & (times < hi)
        return float(notional[mask].sum())

    utc = decision.astimezone(UTC)
    for side in ("long", "short"):
        state[f"{side}_3h_usd"] = total(side, utc - WINDOW, utc)
        if not ready or collected_from is None:
            state[f"{side}_median_3h_usd"] = None
            continue
        start = max(utc - BASELINE, collected_from.astimezone(UTC))
        windows = []
        end = utc - WINDOW
        while end - WINDOW >= start:
            windows.append(total(side, end - WINDOW, end))
            end -= WINDOW
        state[f"{side}_median_3h_usd"] = float(np.median(windows)) if windows else None
    return state


def fires(state: dict[str, Any]) -> list[str]:
    """The rules that fire on a decision's liquidation state."""
    if not state.get("ready"):
        return []
    fired = []
    for rule in RULES:
        median = state.get(f"{rule.liquidated}_median_3h_usd")
        last = state.get(f"{rule.liquidated}_3h_usd") or 0.0
        if median is not None and median > 0 and last >= MULTIPLE * median:
            fired.append(rule.name)
    return fired


def counted(records: Iterable[dict], rule: str) -> list[datetime]:
    """Decision times of the rule's counted fires: logged from REGISTERED_AT, one per
    24 hours (the next counts from the previous one's exit)."""
    out: list[datetime] = []
    for record in sorted(records, key=lambda r: r["decision_time"]):
        moment = datetime.fromisoformat(record["decision_time"])
        if moment < REGISTERED_AT or rule not in record.get("btc_v3", []):
            continue
        if out and moment < out[-1] + timedelta(hours=HORIZON_HOURS):
            continue
        out.append(moment)
    return out


@dataclass
class Verdict:
    rule: Rule
    fired: int
    closed: int
    mean: float | None
    p: float | None
    status: str  # collecting / passed / failed / no power


def evaluate(
    records: list[dict], outcomes: dict[tuple[datetime, str], float], today: date
) -> list[Verdict]:
    """Each rule's state: the decision is taken on its first N_DECIDE closed counted fires."""
    from scipy import stats

    verdicts = []
    for rule in RULES:
        times = counted(records, rule.name)
        nets = [outcomes[(t, rule.side)] for t in times if (t, rule.side) in outcomes]
        first = nets[:N_DECIDE]
        mean = float(np.mean(first)) if first else None
        p = None
        if len(first) >= 2 and float(np.std(first, ddof=1)) > 0:
            result = stats.ttest_1samp(first, 0.0, alternative="greater")
            p = float(result.pvalue)  # pyright: ignore[reportAttributeAccessIssue]
        if len(first) >= N_DECIDE:
            status = (
                "passed"
                if mean is not None and mean > 0 and p is not None and p < ALPHA
                else "failed"
            )
        elif today > DEADLINE:
            status = "no power"
        else:
            status = "collecting"
        verdicts.append(Verdict(rule, len(times), len(nets), mean, p, status))
    return verdicts


def summary(verdicts: list[Verdict], fired_now: list[str]) -> str:
    """The BTC message's part on btc_v3."""
    parts = []
    for v in verdicts:
        text = f"{v.rule.name} {v.closed}/{N_DECIDE} closed"
        if v.status != "collecting":
            text += f" {v.status.upper()}"
        if v.mean is not None and v.status != "collecting":
            text += (
                f" (mean {v.mean:+.2%}, p {v.p:.3f})"
                if v.p is not None
                else f" (mean {v.mean:+.2%})"
            )
        parts.append(text)
    head = f"btc_v3 (forward test from {REGISTERED_AT:%Y-%m-%d}): none fires; "
    if fired_now:
        names = ", ".join(r.text for r in RULES if r.name in fired_now)
        head = f"btc_v3 FIRES (forward test, not a signal): {names}; "
    return head + ", ".join(parts)
