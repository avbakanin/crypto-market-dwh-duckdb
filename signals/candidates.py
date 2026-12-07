"""Candidates: engine rules past gate 5 in a paper record, gates 6-7 (docs/hypothesis_engine.md).

data/signals/candidates/ (not a cache, backed up with data/signals):
- registry.jsonl, append-only: a survivor registers once, on the day of the engine run
  that first kept it (research/engine.py), with its history and its posterior on the
  gate-3 family. Its entries start on the next decision day.
- log/<D>.json, written once per decision day before the entry (01:00 UTC) and chained by
  hash like the forward test's log (signals/journal.py): per registered rule the members
  meeting its condition on D, with the probabilities quoted that day (calibration), or
  missed (no run before the entry), or inactive (killed or demoted).
- status.json, derived (rebuilt from the log and the labels every day): per rule the
  closed trades, the posterior and the gate 6/7 state; per entry its outcome. The
  dashboard reads it through dbt.

Gate 6 (evidence, forward): the posterior P(mean net > 0) is the registration posterior
updated by the closed trades (normal, block-bootstrap standard error by day, from 10 trade
days on). The unit of evidence is a trade day (a decision day with closed entries): a
market-wide rule enters most members at once, and its entries of a day are one bet. A rule
is ready for promotion after >= 60 trade days and >= 183 days with P >= 0.95 both on the
registration prior and on the forward record alone (flat prior); it is killed at any point
after >= 20 trade days when P < 0.2 on the prior or P < 0.05 on the forward record alone.
The forward-only conditions exist because the prior comes from one validation period
(2023-07 .. 2025-06, one bull market): on it a forward edge of +0.5 % a trade read ready
after 60 trade days, and -2 % a trade was not killed (review 2026-12-04). A ready rule
becomes a SIGNAL only by the owner's line in config/candidate_promotions.csv. Gate 7: a
signal is demoted when its last 90 days of trades alone (flat prior) give P(mean net > 0)
< 0.2: on the registration prior a decay would hide for months (90 days at -3 % a trade
still read 0.67).
Killed and demoted are final.
Event costs and labels are the engine's (research.engine.read_labels).

Instruments (research/instruments.py): a rule that times the market may be traded through
BTCUSDT, ETHUSDT or the day's top-10 by turnover instead of its coins. The decision is made
once per rule (instruments.jsonl, append-only); from the next decision day the log records
what is offered: on a day the rule fires, the instrument's legs as its entries, with the
instrument and the number of members meeting the rule. Gate 6 then follows the
instrument's posterior and history (entries logged before the decision stay as logged).
"""

from __future__ import annotations

import csv
import json
import math
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import numpy as np
import pandas as pd

from research import grammar, stats
from research.config import MAINTENANCE_MARGIN, SEED
from research.grammar import Rule
from signals import crashes, journal
from signals.models import create_once

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CANDIDATES_DIR = PROJECT_ROOT / "data" / "signals" / "candidates"
PROMOTIONS = PROJECT_ROOT / "config" / "candidate_promotions.csv"

ENTRIES, NO_ENTRIES, MISSED, INACTIVE = "entries", "no_entries", "missed", "inactive"
CANDIDATE, READY, SIGNAL, KILLED, DEMOTED = "candidate", "ready", "signal", "killed", "demoted"
ACTIVE = (CANDIDATE, READY, SIGNAL)

PROMOTE_MIN_TRADE_DAYS = 60
MIN_UPDATE_DAYS = 10  # trade days before the forward record moves the mean
SE_FLOOR = 0.002  # a degenerate bootstrap (identical days) neither freezes nor overstates
PROMOTE_MIN_DAYS = 183  # as the forward test (signals/registry.py)
PROMOTE_P = 0.95
KILL_MIN_TRADE_DAYS = 20
KILL_P = 0.20
FORWARD_KILL_P = 0.05  # of the forward record alone (flat prior): its 95 % interval below 0
DEMOTE_WINDOW_DAYS = 90
DEMOTE_P = 0.20  # of the 90-day window alone (flat prior), as the kill line
SAMPLES = 2_000
SLIPPAGE_LIMIT_BPS = 10  # the size quoted per entry keeps the book's slippage below this
DEPTH_SLIPPAGE_BPS = 50  # research.engine.DEPTH_SLIPPAGE_BPS: half the 1 % band
ENTRIES_SHOWN = 6
MARKET_SHOWN = 3
MAX_LEVERAGE = 20
EPOCH = date(1970, 1, 1)
RULE_COINS = "rule"  # the members meeting the rule, equal weights
INSTRUMENT_SYMBOLS = {"btc": "BTCUSDT", "eth": "ETHUSDT"}
TOP_N = 10
INSTRUMENTS = ("btc", "eth", "top10")
INSTRUMENTS_FILE = "instruments.jsonl"
# No prior: the window's evidence alone (a sd this wide leaves the forward estimate as is).
FLAT = {"mean": 0.0, "sd": 1e6, "hit_alpha": 1.0, "hit_beta": 1.0}


def utc_now() -> datetime:
    return datetime.now(UTC)


class CandidateError(RuntimeError):
    """The registry or the log is not what it must be: nothing is logged until fixed."""


# --- registry -------------------------------------------------------------------------


def read_registry(path: Path) -> list[dict]:
    if not path.is_file():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def register(survivors: list[dict], run_id: str, day: date, path: Path) -> list[dict]:
    """Append the survivors not registered yet; the new registrations."""
    known = {r["hash"] for r in read_registry(path)}
    new = [
        {
            "hash": s["hash"],
            "text": s["text"],
            "definition": s["definition"],
            "registered_on": day.isoformat(),
            "run_id": run_id,
            "history": s["full_period"],
            "posterior": s["posterior"],
        }
        for s in survivors
        if s["hash"] not in known and s.get("posterior")
    ]
    if new:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8", newline="\n") as out:
            for entry in new:
                out.write(json.dumps(entry, sort_keys=True) + "\n")
    return new


def followed_on(registry: list[dict], day: date) -> list[dict]:
    """Rules whose entries are logged on `day`: registered before it."""
    return [r for r in registry if date.fromisoformat(r["registered_on"]) < day]


def read_promotions(path: Path = PROMOTIONS) -> dict[str, date]:
    """The owner's confirmations: rule hash -> the day it became a signal."""
    if not path.is_file():
        return {}
    with path.open(encoding="utf-8", newline="") as rows:
        return {r["hash"]: date.fromisoformat(r["promoted_on"]) for r in csv.DictReader(rows)}


def instrument_rows(symbols: np.ndarray, ranks: np.ndarray, instrument: str) -> np.ndarray:
    """The positions of an instrument among members (of one day or many): its contract, or
    the members ranked within the top TOP_N by turnover. One definition for the history
    (research/instruments.py) and the log."""
    if instrument == "top10":
        return np.asarray(ranks, dtype=float) <= TOP_N
    return np.asarray(symbols) == INSTRUMENT_SYMBOLS[instrument]


def read_instruments(path: Path) -> dict[str, dict]:
    """The first decision per rule hash (append-only: a rule is decided once)."""
    out: dict[str, dict] = {}
    for decision in read_registry(path):
        out.setdefault(decision["hash"], decision)
    return out


def instrument_on(decision: dict | None, day: date) -> str | None:
    """The instrument offered on `day` instead of the rule's coins, or None."""
    if decision is None or decision["instrument"] == RULE_COINS:
        return None
    return decision["instrument"] if date.fromisoformat(decision["decided_on"]) < day else None


def with_instruments(registry: list[dict], decisions: dict[str, dict]) -> list[dict]:
    """Registrations as gate 6 and the message follow them: a rule traded through an
    instrument quotes the instrument's history and posterior; `coins` keeps the history of
    the rule's coins on the same days (per trade day), for comparison. A rule that keeps
    its coins carries the comparison only (`alternatives`, for the message)."""
    out = []
    for registration in registry:
        decision = decisions.get(registration["hash"])
        if decision is None:
            out.append(registration)
            continue
        if decision["instrument"] == RULE_COINS:
            out.append({**registration, "alternatives": decision["comparison"]})
            continue
        out.append(
            {
                **registration,
                "instrument": decision["instrument"],
                "history": decision["history"],
                "posterior": decision["posterior"],
                "coins": decision["comparison"][RULE_COINS],
            }
        )
    return out


def effective_registry(candidates_dir: Path) -> list[dict]:
    return with_instruments(
        read_registry(candidates_dir / "registry.jsonl"),
        read_instruments(candidates_dir / INSTRUMENTS_FILE),
    )


# --- the log --------------------------------------------------------------------------


def first_day(registry: list[dict]) -> date | None:
    days = [date.fromisoformat(r["registered_on"]) for r in registry]
    return min(days) + timedelta(days=1) if days else None


def verify(log_dir: Path, registry: list[dict]) -> tuple[date | None, str]:
    """Check the chain from the first decision day; the last logged day and its hash."""
    previous_hash, previous_day = journal.GENESIS, None
    start = first_day(registry)
    for day in journal.logged_days(log_dir):
        expected = start if previous_day is None else previous_day + timedelta(days=1)
        if day != expected:
            raise CandidateError(f"candidate log jumps to {day}, expected {expected}")
        body = journal.path_for(log_dir, day).read_bytes()
        document = json.loads(body)
        if document.get("decision_date") != day.isoformat():
            raise CandidateError(f"{day}.json: decision_date {document.get('decision_date')}")
        if document.get("prev_sha256") != previous_hash:
            raise CandidateError(f"{day}.json: chain broken (previous day's file changed)")
        rules = document.get("rules", [])
        expected_rules = sorted(r["hash"] for r in followed_on(registry, day))
        if sorted(r["hash"] for r in rules) != expected_rules:
            raise CandidateError(f"{day}.json: rules differ from the registry")
        logged_at = datetime.fromisoformat(document["logged_at"])
        if any(r["status"] != MISSED for r in rules) and logged_at >= journal.entry_time(day):
            raise CandidateError(f"{day}.json: entries logged after the entry time")
        previous_hash, previous_day = journal.sha256_bytes(body), day
    return previous_day, previous_hash


def write_day(log_dir: Path, day: date, rules: list[dict], prev_sha256: str, now: datetime) -> str:
    document = {
        "decision_date": day.isoformat(),
        "entry_time": journal.entry_time(day).isoformat(),
        "logged_at": now.astimezone(UTC).isoformat(),
        "prev_sha256": prev_sha256,
        "rules": sorted(rules, key=lambda r: r["hash"]),
    }
    body = journal.encode(document)
    create_once(journal.path_for(log_dir, day), body)
    return journal.sha256_bytes(body)


def read_log(log_dir: Path) -> list[dict]:
    days = journal.logged_days(log_dir)
    return [json.loads(journal.path_for(log_dir, d).read_bytes()) for d in days]


def logged_entries(documents: Iterable[dict]) -> pd.DataFrame:
    """One row per logged entry: decision_date, hash, symbol, side, horizon, quoted p."""
    rows = [
        {
            "decision_date": pd.Timestamp(doc["decision_date"]),
            "hash": rule["hash"],
            "side": rule["side"],
            "horizon": rule["horizon_days"],
            "p_edge": rule["p_edge"],
            "p_hit": rule["p_hit"],
            "expected_net": rule.get("expected_net", np.nan),  # logged since 2026-12-03
            **entry,
        }
        for doc in documents
        for rule in doc["rules"]
        if rule["status"] == ENTRIES
        for entry in rule["entries"]
    ]
    columns = [
        "decision_date", "hash", "side", "horizon", "p_edge", "p_hit", "expected_net", "symbol"
    ]  # fmt: skip
    frame = pd.DataFrame(rows) if rows else pd.DataFrame(columns=[*columns, "turnover_rank"])
    frame["decision_date"] = pd.to_datetime(frame["decision_date"]).astype("datetime64[ns]")
    return frame


# --- outcomes and gates 6-7 -----------------------------------------------------------


def outcomes(entries: pd.DataFrame, labels: pd.DataFrame) -> pd.DataFrame:
    """Entries with their net, MAE and MFE once the label exists (closed)."""
    out = entries.reset_index(drop=True)
    labels = labels.assign(
        decision_date=pd.to_datetime(labels["decision_date"]).astype("datetime64[ns]")
    )
    merged = out.merge(labels, on=["decision_date", "symbol"], how="left")
    side = merged["side"].to_numpy()
    horizon = merged["horizon"].to_numpy()
    for k, name in enumerate(("net", "mae", "mfe")):
        values = np.full(len(merged), np.nan)
        for h in np.unique(horizon):
            for side_name, columns in grammar.SIDE_LABELS.items():
                column = f"{columns[k]}_{int(h)}"
                pick = (horizon == h) & (side == side_name)
                if column in merged:
                    values[pick] = merged[column].to_numpy(dtype=float)[pick]
        out[name] = values
    out["closed"] = ~np.isnan(out["net"].to_numpy(dtype=float))
    return out


def day_numbers(frame: pd.DataFrame) -> np.ndarray:
    return frame["decision_date"].to_numpy().astype("datetime64[D]").astype(np.int64)


def update(prior: dict, closed: pd.DataFrame, horizon: int) -> dict:
    """The registration posterior updated by closed trades: mean net (normal, standard
    error from a block bootstrap over decision days) and hit rate (beta, weighted to the
    number of distinct days)."""
    mean, sd = prior["mean"], prior["sd"]
    alpha, beta = prior["hit_alpha"], prior["hit_beta"]
    net = closed["net"].to_numpy(dtype=float)
    days = day_numbers(closed)
    n_days = int(np.unique(days).size)
    if n_days >= MIN_UPDATE_DAYS:
        offset = days - days.min()
        span = int(offset.max()) + 1
        sums = np.bincount(offset, weights=net, minlength=span)
        counts = np.bincount(offset, minlength=span).astype(float)
        index = stats.bootstrap_index(span, max(7, horizon), SAMPLES, SEED)
        forward, boot = stats.block_bootstrap_sums(sums, counts, index)
        se = max(float(np.std(boot, ddof=1)), SE_FLOOR)
        precision = 1 / sd**2 + 1 / se**2
        mean = (mean / sd**2 + forward / se**2) / precision
        sd = math.sqrt(1 / precision)
    if len(net):
        weight = n_days / len(net)
        hits = float((net > 0).sum())
        alpha += hits * weight
        beta += (len(net) - hits) * weight
    return {
        "mean": mean,
        "sd": sd,
        "p_edge": 0.5 * math.erfc(-mean / sd / math.sqrt(2)),
        "hit_alpha": alpha,
        "hit_beta": beta,
        "p_hit": alpha / (alpha + beta),
    }


@dataclass
class State:
    state: str
    since: date | None
    posterior: dict
    closed: int  # closed entries
    trade_days: int  # distinct decision days among them: the unit of evidence
    days_running: int
    forward_p_edge: float = 0.5  # P(mean net > 0) of the forward record alone (flat prior)


def rule_state(
    registration: dict, closed: pd.DataFrame, today: date, promoted_on: date | None
) -> State:
    """Gates 6-7 from the closed trades (sorted by decision day): killed or demoted at the
    first day the rule crossed the line, ready, a signal, or still a candidate."""
    prior, horizon = registration["posterior"], int(registration["definition"]["horizon"])
    registered = date.fromisoformat(registration["registered_on"])
    closed = closed.sort_values("decision_date", kind="stable").reset_index(drop=True)
    days = day_numbers(closed)
    days_running = (today - registered).days
    unique_days = np.unique(days)
    for k, day in enumerate(unique_days, start=1):
        seen = closed.iloc[: int(np.searchsorted(days, day, side="right"))]
        on = EPOCH + timedelta(days=int(day))
        if k >= KILL_MIN_TRADE_DAYS:
            post, alone = update(prior, seen, horizon), update(FLAT, seen, horizon)["p_edge"]
            if post["p_edge"] < KILL_P or alone < FORWARD_KILL_P:
                return State(KILLED, on, post, len(seen), k, days_running, alone)
        if promoted_on is not None and on >= promoted_on:
            first = int(np.searchsorted(days, day - DEMOTE_WINDOW_DAYS, side="right"))
            if update(FLAT, seen.iloc[first:], horizon)["p_edge"] < DEMOTE_P:
                post = update(prior, seen, horizon)
                alone = update(FLAT, seen, horizon)["p_edge"]
                return State(DEMOTED, on, post, len(seen), k, days_running, alone)
    post = update(prior, closed, horizon)
    alone = update(FLAT, closed, horizon)["p_edge"]
    trade_days = len(unique_days)
    if promoted_on is not None:
        return State(SIGNAL, promoted_on, post, len(closed), trade_days, days_running, alone)
    ready = (
        trade_days >= PROMOTE_MIN_TRADE_DAYS
        and days_running >= PROMOTE_MIN_DAYS
        and post["p_edge"] >= PROMOTE_P
        and alone >= PROMOTE_P
    )
    state = READY if ready else CANDIDATE
    return State(state, None, post, len(closed), trade_days, days_running, alone)


def states(
    registry: list[dict], scored: pd.DataFrame, today: date, promotions: dict[str, date]
) -> dict[str, State]:
    out = {}
    for registration in registry:
        pick = scored["hash"].to_numpy() == registration["hash"]
        mine = scored.loc[pick & scored["closed"].to_numpy(dtype=bool)]
        out[registration["hash"]] = rule_state(
            registration, mine, today, promotions.get(registration["hash"])
        )
    return out


# --- today's entries ------------------------------------------------------------------


def hedge_ratios(frame: pd.DataFrame) -> np.ndarray:
    """Hedged sides: BTCUSDT x the beta of the decision day (research.engine.hedge_ratio);
    NaN for BTCUSDT itself and members without a beta (no hedged trade)."""
    ratio = np.clip(frame["beta_btc_30d"].to_numpy(dtype=float), 0.0, grammar.HEDGE_MAX_BETA)
    ratio[frame["symbol"].to_numpy() == grammar.HEDGE_SYMBOL] = np.nan
    return ratio


def rule_masks(features: pd.DataFrame, rules: list[Rule]) -> tuple[pd.DataFrame, list[np.ndarray]]:
    """`features` sorted by (decision_date, symbol), and per rule the rows meeting it with
    point-in-time thresholds (each month reads the months before); a hedged rule also
    needs a hedge. What the log enters and what the monitor compares with the history."""
    names = sorted({c.feature for r in rules for c in r.conditions})
    features = features.sort_values(["decision_date", "symbol"], kind="stable")
    features = features.reset_index(drop=True)
    for f in names:
        features[f] = np.asarray(pd.to_numeric(features[f], errors="coerce"), dtype=float)
    th = grammar.thresholds(features, tuple(names))
    month_index = th.month_index(cast(pd.Series, features["decision_date"]))

    def x(feature: str) -> np.ndarray:
        return features[feature].to_numpy(dtype=float)

    hedgeable = np.zeros(0, dtype=bool)
    if any(rule.hedged for rule in rules):
        hedgeable = ~np.isnan(hedge_ratios(features))
    masks = []
    for rule in rules:
        hit = grammar.mask(th, month_index, x, rule.conditions)
        masks.append(hit & hedgeable if rule.hedged else hit)
    return features, masks


def todays_entries(features: pd.DataFrame, rules: list[Rule], day: date) -> list[list[dict]]:
    """Members of `day` meeting each rule, by turnover rank. `features` holds every decision
    day up to `day` (the thresholds read the months before)."""
    features, masks = rule_masks(features, rules)
    pick = features["decision_date"].to_numpy() == np.datetime64(day, "ns")
    today = features.loc[pick].reset_index(drop=True)
    symbols = today["symbol"].to_numpy()
    ranks = today["turnover_rank"].to_numpy()
    ratio = hedge_ratios(today) if any(rule.hedged for rule in rules) else np.zeros(0)
    out = []
    for rule, hit_all in zip(rules, masks, strict=True):
        rows = np.flatnonzero(hit_all[pick])
        rows = rows[np.argsort(ranks[rows], kind="stable")]
        entries = [{"symbol": str(symbols[i]), "turnover_rank": int(ranks[i])} for i in rows]
        if rule.hedged:
            for entry, i in zip(entries, rows, strict=True):
                entry["hedge_ratio"] = round(float(ratio[i]), 4)
        out.append(entries)
    return out


def instrument_legs(
    features: pd.DataFrame, day: date, instruments: list[str | None]
) -> list[tuple[str, list[dict]] | None]:
    """Per rule: its instrument on `day` and the instrument's members, by turnover rank."""
    pick = features["decision_date"].to_numpy() == np.datetime64(day, "ns")
    today = features.loc[pick]
    symbols, ranks = today["symbol"].to_numpy(), today["turnover_rank"].to_numpy(dtype=float)
    out: list[tuple[str, list[dict]] | None] = []
    for instrument in instruments:
        if instrument is None:
            out.append(None)
            continue
        rows = np.flatnonzero(instrument_rows(symbols, ranks, instrument))
        rows = rows[np.argsort(ranks[rows], kind="stable")]
        legs = [{"symbol": str(symbols[i]), "turnover_rank": int(ranks[i])} for i in rows]
        out.append((instrument, legs))
    return out


def day_rules(
    followed: list[dict],
    found: list[list[dict]] | None,
    current: dict[str, State],
    offered: list[tuple[str, list[dict]] | None] | None = None,
) -> list[dict]:
    """The log's rules of a day: entries (or none) of active rules, inactive ones, or every
    rule missed when `found` is None. A rule with an instrument in `offered` enters the
    instrument's legs on the days it fires (members: how many coins met it)."""
    rules = []
    for i, registration in enumerate(followed):
        state = current[registration["hash"]]
        rule = {
            "hash": registration["hash"],
            "side": registration["definition"]["side"],
            "horizon_days": registration["definition"]["horizon"],
            "state": state.state,
            "p_edge": state.posterior["p_edge"],
            "p_hit": state.posterior["p_hit"],
            "expected_net": state.posterior["mean"],  # per entry: the monitor's calibration
        }
        if found is None:
            rule.update(status=MISSED, entries=[])
        elif state.state not in ACTIVE:
            rule.update(status=INACTIVE, entries=[])
        elif offered is None or offered[i] is None:
            rule.update(status=ENTRIES if found[i] else NO_ENTRIES, entries=found[i])
        else:
            instrument, legs = cast(tuple[str, list[dict]], offered[i])
            entries = legs if found[i] else []
            rule.update(
                status=ENTRIES if entries else NO_ENTRIES,
                entries=entries,
                instrument=instrument,
                members=len(found[i]),
            )
        rules.append(rule)
    return rules


# --- the message ----------------------------------------------------------------------


def pct(value: float | None, spec: str = "+.1%") -> str:
    return "n/a" if value is None or pd.isna(value) else format(value, spec)


def leverage(mae_p10: float) -> int:
    """The highest leverage whose isolated position survives the MAE p10."""
    return max(1, min(MAX_LEVERAGE, math.floor(1 / (abs(mae_p10) + MAINTENANCE_MARGIN))))


def money(value: float) -> str:
    return f"${value / 1e6:.1f}M" if value >= 1e6 else f"${value / 1e3:.0f}k"


def probability(p: float) -> str:
    return ">0.99" if p > 0.99 else f"{p:.2f}"


def book_size(depth: dict[str, float], symbol: str) -> float | None:
    """The notional whose slippage stays at SLIPPAGE_LIMIT_BPS; None without book depth."""
    side_depth = depth.get(symbol)
    if side_depth is None or pd.isna(side_depth):
        return None
    return side_depth * SLIPPAGE_LIMIT_BPS / DEPTH_SLIPPAGE_BPS


def entry_line(entry: dict, depth: dict[str, float]) -> str:
    size = book_size(depth, entry["symbol"])
    if size is None:
        book = "no book depth"
    else:
        book = (
            f"depth ±1 % {money(depth[entry['symbol']])}, <= {money(size)} at "
            f"{SLIPPAGE_LIMIT_BPS} bps"
        )
    hedge = ""
    if "hedge_ratio" in entry:
        hedge = f", hedge {grammar.HEDGE_SYMBOL} x{entry['hedge_ratio']:.2f} of its notional"
    return f"{entry['symbol']} (#{entry['turnover_rank']}, {book}{hedge})"


def is_market_timing(history: dict) -> bool:
    """The rule earns about what the day's average member earns: its bet is the market."""
    return history["mean_excess"] < 0.2 * history["mean_net"]


def instrument_label(instrument: str) -> str:
    return INSTRUMENT_SYMBOLS.get(instrument) or f"the top-{TOP_N} by turnover, equal weights"


def alternatives_line(comparison: dict) -> str:
    """The instruments on the rule's days, per trade day, when none was as good."""
    cells = [
        f"{INSTRUMENT_SYMBOLS.get(name, f'top-{TOP_N}').removesuffix('USDT')} "
        f"{pct(comparison[name]['mean_net'])} (MAE p10 {pct(comparison[name]['mae_p10'], '.0%')})"
        for name in INSTRUMENTS
    ]
    coins = comparison[RULE_COINS]
    return (
        f"  on its days, per day: coins {pct(coins['mean_net'])} (MAE p10 "
        f"{pct(coins['mae_p10'], '.0%')}), {', '.join(cells)}; no instrument as good: coins kept"
    )


def side_text(side: str) -> str:
    """LONG, SHORT, or the hedged pair: SHORT + LONG BTCUSDT."""
    if side not in grammar.HEDGED_SIDES:
        return side.upper()
    own = side.removesuffix("_hedged")
    other = "short" if own == "long" else "long"
    return f"{own.upper()} + {other.upper()} {grammar.HEDGE_SYMBOL} (beta)"


def forward_alone(state: State) -> str:
    """The forward record's own P (gate 6 reads it too), once it moves (MIN_UPDATE_DAYS)."""
    if state.trade_days < MIN_UPDATE_DAYS:
        return ""
    return f", alone P {probability(state.forward_p_edge)}"


def rule_block(registration: dict, logged: dict, state: State, depth: dict[str, float]) -> str:
    history, post = registration["history"], state.posterior
    side = side_text(registration["definition"]["side"])
    entries = logged["entries"]
    if logged.get("instrument"):
        label, coins_history = instrument_label(logged["instrument"]), registration["coins"]
        shown = ", ".join(entry_line(e, depth) for e in entries[:MARKET_SHOWN])
        more = f" +{len(entries) - MARKET_SHOWN} more" if len(entries) > MARKET_SHOWN else ""
        coins = (
            f"  trade {label}: {shown}{more} - instead of the {logged['members']} members "
            f"meeting the rule (on its days their mean {pct(coins_history['mean_net'])}, "
            f"MAE p10 {pct(coins_history['mae_p10'], '.0%')})"
        )
        excess = f"per trade day; vs the day's average member {pct(history['mean_excess'])}"
        cases = f"{history['days']:,} trade days"
    elif is_market_timing(history):
        shown = ", ".join(entry_line(e, depth) for e in entries[:MARKET_SHOWN])
        members = f"{len(entries)} members: a market bet; the most traded"
        coins = f"  {members} - {shown}"
        excess = f"≈ market timing (vs the day's average member {pct(history['mean_excess'])})"
        cases = f"{history['events']:,} cases"
        if registration.get("alternatives"):
            coins += "\n" + alternatives_line(registration["alternatives"])
    else:
        shown = ", ".join(entry_line(e, depth) for e in entries[:ENTRIES_SHOWN])
        more = f" +{len(entries) - ENTRIES_SHOWN} more" if len(entries) > ENTRIES_SHOWN else ""
        coins = f"  {shown}{more}"
        excess = f"vs the day's average member {pct(history['mean_excess'])}"
        cases = f"{history['events']:,} cases"
    return "\n".join(
        [
            f"{registration['text'].split(' -> ')[0]} -> {side} "
            f"{registration['definition']['horizon']}d · {state.state.upper()}",
            f"  P(edge>0) {probability(post['p_edge'])}, hit ~{post['p_hit']:.0%}, expected net "
            f"{pct(post['mean'])} · history {cases}: median "
            f"{pct(history['median_net'])}, mean {pct(history['mean_net'])}; {excess}",
            f"  stop beyond MAE p10 {pct(history['mae_p10'], '.0%')} (survives <= "
            f"{leverage(history['mae_p10'])}x) · target MFE median "
            f"{pct(history['mfe_median'], '+.0%')} · forward {state.trade_days} trade days "
            f"closed since {registration['registered_on']}{forward_alone(state)}",
            coins,
        ]
    )


def bets(logged: list[dict], by_hash: dict[str, dict]) -> list[list[dict]]:
    """Today's rules with entries, joined into one bet when they trade the same side and
    share a coin (transitively); a rule on an instrument stays alone. In log order."""
    groups: list[tuple[str | None, set[str], list[dict]]] = []
    for rule in logged:
        side = by_hash[rule["hash"]]["definition"]["side"]
        coins = {e["symbol"] for e in rule["entries"]}
        if rule.get("instrument"):
            groups.append((None, coins, [rule]))
            continue
        joined = [g for g in groups if g[0] == side and g[1] & coins]
        rest = [g for g in groups if not any(g is j for j in joined)]
        members = [r for g in joined for r in g[2]] + [rule]
        merged = (side, coins.union(*(g[1] for g in joined)), members)
        groups = rest + [merged]
    order = {r["hash"]: i for i, r in enumerate(logged)}
    ordered = [sorted(g[2], key=lambda r: order[r["hash"]]) for g in groups]
    return sorted(ordered, key=lambda g: order[g[0]["hash"]])


def bet_size_line(ranked: list[dict], depth: dict[str, float]) -> str:
    """The whole bet at equal weights: every coin's share keeps its slippage at the limit,
    so the total is the coin count times the thinnest book's size."""
    sizes = [(book_size(depth, e["symbol"]), e["symbol"]) for e in ranked]
    sized = [(size, symbol) for size, symbol in sizes if size is not None]
    missing = len(ranked) - len(sized)
    if not sized:
        return f"  size: no book depth for the {len(ranked)} coins"
    thinnest, symbol = min(sized)
    text = (
        f"  size: <= {money(thinnest * len(sized))} in all at equal weights over "
        f"{len(sized)} coins, each <= {SLIPPAGE_LIMIT_BPS} bps (thinnest {symbol} "
        f"{money(thinnest)})"
    )
    return text + (f"; {missing} without book depth, not sized" if missing else "")


def bet_block(
    day: date,
    registrations: list[dict],
    logged: list[dict],
    states: list[State],
    depth: dict[str, float],
) -> str:
    """Several rules that fired on the same coins: one position, not several bets."""
    side = registrations[0]["definition"]["side"]
    coins: dict[str, dict] = {}
    for rule in logged:
        coins |= {e["symbol"]: e for e in rule["entries"]}
    ranked = sorted(coins.values(), key=lambda e: (e["turnover_rank"], e["symbol"]))
    shown = ", ".join(entry_line(e, depth) for e in ranked[:MARKET_SHOWN])
    if side in ("long", "short") and all(is_market_timing(r["history"]) for r in registrations):
        what = f"one bet on a market {'rebound' if side == 'long' else 'drop'}"
    else:
        what = "one bet on the same coins"
    lines = [
        f"{len(logged)} rules = {what}: {side_text(side)}, {len(ranked)} coins; "
        f"the most traded - {shown}"
    ]
    common = set.intersection(*({e["symbol"] for e in r["entries"]} for r in logged))
    if 0 < len(common) < len(ranked):
        listed = [e["symbol"] for e in ranked if e["symbol"] in common]
        more = f" +{len(listed) - ENTRIES_SHOWN} more" if len(listed) > ENTRIES_SHOWN else ""
        lines.append(f"  in all {len(logged)}: {', '.join(listed[:ENTRIES_SHOWN])}{more}")
    horizons = sorted({r["definition"]["horizon"] for r in registrations})
    exits = ", ".join(
        f"{journal.entry_time(day) + timedelta(days=h):%Y-%m-%d} ({h}d)" for h in horizons
    )
    lines.append(f"  exit {exits} at {journal.entry_time(day):%H:%M} UTC")
    lines.append(bet_size_line(ranked, depth))
    for registration, rule, state in zip(registrations, logged, states, strict=True):
        history, post = registration["history"], state.posterior
        lines.append(
            f"• {registration['text'].split(' -> ')[0]} · "
            f"{registration['definition']['horizon']}d · {state.state.upper()}: "
            f"P {probability(post['p_edge'])}, hit ~{post['p_hit']:.0%}, expected "
            f"{pct(post['mean'])}; history {history['events']:,} cases, mean "
            f"{pct(history['mean_net'])}; stop MAE p10 {pct(history['mae_p10'], '.0%')} "
            f"(<= {leverage(history['mae_p10'])}x), target MFE {pct(history['mfe_median'], '+.0%')}"
            f"; {len(rule['entries'])} coins; forward {state.trade_days} t.d."
            f"{forward_alone(state)}"
        )
    return "\n".join(lines)


def section(
    day: date,
    registry: list[dict],
    document: dict,
    current: dict[str, State],
    depth: dict[str, float],
    crashed: dict[str, float] | None = None,
) -> str:
    by_hash = {r["hash"]: r for r in registry}
    logged = [r for r in document["rules"] if r["status"] == ENTRIES]
    head = (
        f"🧪 CANDIDATE - tested rules in a paper record, not signals; entry "
        f"{journal.entry_time(day):%Y-%m-%d %H:%M} UTC (02:00 UTC+1)"
    )
    if document["rules"] and all(r["status"] == MISSED for r in document["rules"]):
        return f"{head}\nmissed: logged after the entry time, no entries recorded."
    if not logged:
        followed = sum(r["status"] != INACTIVE for r in document["rules"])
        return f"{head}\nno entries today ({followed} rules followed)."
    blocks = [
        rule_block(by_hash[g[0]["hash"]], g[0], current[g[0]["hash"]], depth)
        if len(g) == 1
        else bet_block(
            day, [by_hash[r["hash"]] for r in g], g, [current[r["hash"]] for r in g], depth
        )
        for g in bets(logged, by_hash)
    ]
    entries = sorted(
        (e for r in logged for e in r["entries"]), key=lambda e: (e["turnover_rank"], e["symbol"])
    )
    warning = crashes.note(crashed or {}, (e["symbol"] for e in entries))
    if warning:
        head += f"\n{warning}"
    return "\n\n".join([head, *blocks])


# --- the day --------------------------------------------------------------------------


@dataclass
class DayResult:
    document: dict | None  # today's log file, None when no rule is followed yet
    states: dict[str, State]
    late: list[date]


def status_document(
    today: date, registry: list[dict], scored: pd.DataFrame, current: dict[str, State]
) -> dict:
    rules = []
    for r in registry:
        s = current[r["hash"]]
        rules.append(
            {
                "hash": r["hash"],
                "text": r["text"],
                "side": r["definition"]["side"],
                "horizon_days": r["definition"]["horizon"],
                "registered_on": r["registered_on"],
                "instrument": r.get("instrument", RULE_COINS),
                "state": s.state,
                "state_since": s.since.isoformat() if s.since else None,
                "closed_trades": s.closed,
                "closed_trade_days": s.trade_days,
                "days_running": s.days_running,
                "registered_p_edge": r["posterior"]["p_edge"],
                "registered_p_hit": r["posterior"]["p_hit"],
                **{f"post_{k}": v for k, v in s.posterior.items()},
                "forward_p_edge": s.forward_p_edge,
                "history_events": r["history"]["events"],
                "history_mean_net": r["history"]["mean_net"],
                "history_hit_rate": r["history"]["hit_rate"],
                "history_mean_excess": r["history"]["mean_excess"],
            }
        )
    entries = [
        {
            "decision_date": pd.Timestamp(row["decision_date"]).date().isoformat(),
            "hash": row["hash"],
            "symbol": row["symbol"],
            "side": row["side"],
            "horizon_days": int(row["horizon"]),
            "p_edge": float(row["p_edge"]),
            "p_hit": float(row["p_hit"]),
            "closed": bool(row["closed"]),
            **{
                k: (None if pd.isna(row[k]) else float(row[k]))
                for k in ("expected_net", "net", "mae", "mfe")
            },
        }
        for row in scored.to_dict("records")
    ]
    return {"as_of": today.isoformat(), "rules": rules, "entries": entries}


def run_day(
    now: datetime,
    candidates_dir: Path,
    features: pd.DataFrame | None,
    labels: pd.DataFrame,
    promotions: dict[str, date],
    clock: Callable[[], datetime] | None = None,
) -> DayResult:
    """Log the missed days and today's entries (once), rebuild status.json. `features` is
    every decision day up to today, or None when today's are not ready. `clock` is read
    again before today's file is written: entries found after the entry time are not
    logged (the next run logs the day as missed)."""
    today = now.astimezone(UTC).date()
    registry = read_registry(candidates_dir / "registry.jsonl")
    decisions = read_instruments(candidates_dir / INSTRUMENTS_FILE)
    followed_as = with_instruments(registry, decisions)  # gate 6 follows the instrument
    log_dir = candidates_dir / "log"
    last, prev = verify(log_dir, registry)
    start = first_day(registry)
    if start is None:
        return DayResult(None, {}, [])

    def current_states(as_of: date) -> tuple[pd.DataFrame, dict[str, State]]:
        scored = outcomes(logged_entries(read_log(log_dir)), labels)
        return scored, states(followed_as, scored, as_of, promotions)

    late: list[date] = []
    day = start if last is None else last + timedelta(days=1)
    while day <= today and (day < today or now >= journal.entry_time(day)):
        _, current = current_states(day)
        followed = followed_on(registry, day)
        prev = write_day(log_dir, day, day_rules(followed, None, current), prev, now)
        late.append(day)
        day += timedelta(days=1)

    document = None
    if today >= start:
        path = journal.path_for(log_dir, today)
        if not path.exists() and features is not None:
            _, current = current_states(today)
            followed = followed_on(registry, today)
            rules = [Rule.from_definition(r["definition"]) for r in followed]
            found = todays_entries(features, rules, today)
            instruments = [instrument_on(decisions.get(r["hash"]), today) for r in followed]
            offered = instrument_legs(features, today, instruments)
            written = clock() if clock else now
            if written < journal.entry_time(today):
                rules_of_day = day_rules(followed, found, current, offered)
                prev = write_day(log_dir, today, rules_of_day, prev, written)
            else:
                print(f"candidates: {today} decided after its entry; the next run logs it missed")
        if path.exists():
            document = json.loads(path.read_bytes())
    scored, current = current_states(today)
    body = json.dumps(status_document(today, followed_as, scored, current), indent=1) + "\n"
    candidates_dir.mkdir(parents=True, exist_ok=True)
    (candidates_dir / "status.json").write_bytes(body.encode())
    return DayResult(document, current, late)


def depth_for(con: Any, day: date, symbols: list[str]) -> dict[str, float]:
    """The latest min(bid, ask) depth within 1 % at D-2 or before (the archive's lag)."""
    if not symbols:
        return {}
    rows = con.execute(
        "select contract_symbol, arg_max(least(bid_depth_1pct_usdt, ask_depth_1pct_usdt), "
        "trade_date)::double from staging.int_um__book_depth_daily "
        "where trade_date between ? and ? and hours_present >= 20 "
        "and contract_symbol in (select unnest(?)) group by contract_symbol",
        [day - timedelta(days=9), day - timedelta(days=2), symbols],
    ).fetchall()
    return {symbol: depth for symbol, depth in rows}


def daily_section(
    warehouse: Path, now: datetime, candidates_dir: Path, promotions: Path = PROMOTIONS
) -> tuple[str | None, bool]:
    """Today's CANDIDATE section for the morning message, and whether to wait (today's
    features are not complete while its entries are still to be logged)."""
    from research import engine
    from signals import daily
    from signals.run import UNIVERSE_SIZE

    registry = read_registry(candidates_dir / "registry.jsonl")
    start = first_day(registry)
    today = now.astimezone(UTC).date()
    if start is None or today < start:
        return None, False
    with engine.connect(warehouse) as con:
        features = engine.read_features(con)
        labels = engine.read_labels(con)
        pick = features["decision_date"].to_numpy() == np.datetime64(today, "ns")
        rows = features.loc[pick]
        try:
            daily.check_day(rows, today, UNIVERSE_SIZE)
            ready: pd.DataFrame | None = features
        except daily.DataNotReady as error:
            print(f"candidates: {error}")
            ready = None
        result = run_day(now, candidates_dir, ready, labels, read_promotions(promotions), utc_now)
        if result.document is None:
            return None, True
        symbols = sorted({e["symbol"] for r in result.document["rules"] for e in r["entries"]})
        depth = depth_for(con, today, symbols)
        crashed = crashes.drops(con, symbols, now)
    registry = effective_registry(candidates_dir)
    return section(today, registry, result.document, result.states, depth, crashed), False
