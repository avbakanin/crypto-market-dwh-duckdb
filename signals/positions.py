"""The OPEN block of the morning message: the paper positions held now, what exits today
and tomorrow, and which crossed their stop. Answers "when do I get out" for positions
taken on earlier days (their exit and stop were only in the message of their entry).

Positions:
- forward test (data/signals/log/<D>.json): decisions with status "trade", from their entry
  (01:00 UTC of D) to their exit_time; the risk version's stop is stop_loss (the coin moving
  that far against closes both legs);
- candidates (data/signals/candidates/status.json, written by the same morning run): entries
  not closed, from 01:00 UTC of their decision day for horizon_days; the stop is the rule's
  history MAE p10 (registry.jsonl).
Marked to the newest hourly close (staging.int_um__klines_1h); the adverse move is the
worst hourly low (long) or high (short) since the entry. Before costs and funding: the
outcomes that count are the labels (fct_signal_log, fct_um_forward_returns). Reads the
warehouse only.
"""

from __future__ import annotations

import json
import traceback
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

SHOWN = 3  # coins named per line
ENTRY_HOUR = time(1, 0)


@dataclass
class Position:
    source: str  # "forward" / "candidate"
    label: str  # version or rule text
    symbol: str
    side: str
    entry: datetime
    exit: datetime
    stop: float | None  # adverse return that stops it (negative), None without a stop
    hedge_symbol: str | None = None
    hedge_side: str | None = None
    hedge_ratio: float = 0.0
    now_return: float | None = None
    adverse: float | None = None


def sign(side: str) -> int:
    return 1 if side == "long" else -1


def forward_positions(log_dir: Path, now: datetime) -> list[Position]:
    out = []
    for path in sorted(log_dir.glob("*.json")):
        document = json.loads(path.read_text(encoding="utf-8"))
        entry = datetime.fromisoformat(document["entry_time"]).astimezone(UTC)
        for d in document.get("decisions", []):
            if d.get("status") != "trade":
                continue
            exit_time = datetime.fromisoformat(d["exit_time"]).astimezone(UTC)
            if not entry <= now < exit_time:
                continue
            stop = d.get("stop_loss")
            out.append(
                Position(
                    "forward",
                    d["version"],
                    d["symbol"],
                    d["side"],
                    entry,
                    exit_time,
                    None if stop is None else -float(stop),
                    d.get("hedge_symbol"),
                    d.get("hedge_side"),
                    float(d.get("hedge_ratio") or 0),
                )  # fmt: skip
            )
    return out


def candidate_positions(candidates_dir: Path, now: datetime) -> list[Position]:
    status_path = candidates_dir / "status.json"
    if not status_path.is_file():
        return []
    status = json.loads(status_path.read_text(encoding="utf-8"))
    registry_path = candidates_dir / "registry.jsonl"
    stops, texts = {}, {}
    if registry_path.is_file():
        for line in registry_path.read_text(encoding="utf-8").splitlines():
            if line:
                r = json.loads(line)
                stops[r["hash"]] = r.get("history", {}).get("mae_p10")
                texts[r["hash"]] = r["text"]
    out = []
    for e in status.get("entries", []):
        if e.get("closed"):
            continue
        entry = datetime.combine(date.fromisoformat(e["decision_date"]), ENTRY_HOUR, tzinfo=UTC)
        exit_time = entry + timedelta(days=int(e["horizon_days"]))
        if not entry <= now < exit_time:
            continue
        stop = stops.get(e["hash"])
        out.append(
            Position(
                "candidate",
                texts.get(e["hash"], e["hash"]),
                e["symbol"],
                e["side"],
                entry,
                exit_time,
                None if stop is None else float(stop),
            )  # fmt: skip
        )
    return out


def mark(positions: list[Position], prices: pd.DataFrame) -> datetime | None:
    """Fill now_return and adverse from hourly candles (symbol, open_time, open_price,
    high_price, low_price, close_price); the newest close's time, or None without prices."""
    if prices.empty or not positions:
        return None
    prices = prices.sort_values("open_time")
    by_symbol = {s: g for s, g in prices.groupby("symbol")}
    for p in positions:
        coin = by_symbol.get(p.symbol)
        if coin is None:
            continue
        held = coin[coin["open_time"] >= p.entry]
        if held.empty or held["open_time"].iloc[0] != p.entry:
            continue  # no candle at the entry: not marked
        opens, closes = held["open_price"].to_numpy(float), held["close_price"].to_numpy(float)
        entry_price = float(opens[0])
        r = float(closes[-1]) / entry_price - 1
        if p.side == "long":
            p.adverse = float(held["low_price"].to_numpy(float).min()) / entry_price - 1
        else:
            p.adverse = 1 - float(held["high_price"].to_numpy(float).max()) / entry_price
        total = sign(p.side) * r
        if p.hedge_symbol and p.hedge_ratio and p.hedge_side:
            hedge = by_symbol.get(p.hedge_symbol)
            leg = None if hedge is None else hedge[hedge["open_time"] >= p.entry]
            if leg is None or leg.empty or leg["open_time"].iloc[0] != p.entry:
                continue
            leg_close, leg_open = (
                leg["close_price"].to_numpy(float),
                leg["open_price"].to_numpy(float),
            )
            hr = float(leg_close[-1]) / float(leg_open[0]) - 1
            total += sign(p.hedge_side) * p.hedge_ratio * hr
        p.now_return = total
    newest = str(prices["open_time"].max())  # an aware Timestamp: ISO with a space
    return datetime.fromisoformat(newest).astimezone(UTC) + timedelta(hours=1)


def read_prices(con, positions: list[Position]) -> pd.DataFrame:
    symbols = sorted(
        {p.symbol for p in positions} | {p.hedge_symbol for p in positions if p.hedge_symbol}
    )
    if not symbols:
        return pd.DataFrame()
    start = min(p.entry for p in positions)
    holders = ", ".join("?" for _ in symbols)
    df = con.execute(
        "select symbol, open_time, open_price::double as open_price, high_price::double as "
        "high_price, low_price::double as low_price, close_price::double as close_price "
        f"from staging.int_um__klines_1h where open_time >= ? and symbol in ({holders})",
        [start, *symbols],
    ).df()
    df["open_time"] = pd.to_datetime(df["open_time"], utc=True)
    return df


def pct(value: float | None) -> str:
    return "n/a" if value is None else f"{value:+.1%}"


def short(label: str) -> str:
    return label.removeprefix("fwd_lgbm_hedged_").removeprefix("fwd_")


def describe_group(group: list[Position]) -> str:
    """One exit group: the forward positions by name, the candidates summed up."""
    parts = []
    for p in (g for g in group if g.source == "forward"):
        text = f"forward {short(p.label)} {p.side.upper()} {p.symbol}"
        if p.hedge_ratio and p.hedge_symbol:
            text += f" + {(p.hedge_side or '').upper()} {p.hedge_symbol} x{p.hedge_ratio:.2f}"
        parts.append(f"{text} {pct(p.now_return)}")
    cands = [g for g in group if g.source == "candidate"]
    if cands:
        marked = sorted(
            (c for c in cands if c.now_return is not None), key=lambda c: c.now_return or 0
        )
        rules = len({c.label for c in cands})
        sides = "/".join(sorted({c.side.upper() for c in cands}))
        text = f"candidates {sides} {len(cands)} coins of {rules} rule(s)"
        if marked:
            mean = float(np.mean([c.now_return or 0.0 for c in marked]))
            text += (
                f", mean {pct(mean)} (best {marked[-1].symbol} {pct(marked[-1].now_return)}, "
                f"worst {marked[0].symbol} {pct(marked[0].now_return)})"
            )
        parts.append(text)
    return "; ".join(parts)


def section(positions: list[Position], now: datetime, prices_to: datetime | None) -> str | None:
    if not positions:
        return None
    to = "" if prices_to is None else f", prices to {prices_to:%H:%M} UTC"
    lines = [f"⏰ OPEN - paper positions{to}, before costs and funding"]
    today = now.astimezone(UTC).date()
    for label, day in (("Exit today", today), ("Exit tomorrow", today + timedelta(days=1))):
        group = [p for p in positions if p.exit.date() == day]
        if group:
            lines.append(f"{label} {group[0].exit:%H:%M} UTC: {describe_group(group)}")
    crossed = [
        p for p in positions if p.stop is not None and p.adverse is not None and p.adverse <= p.stop
    ]
    if crossed:
        crossed.sort(key=lambda p: (p.adverse or 0) - (p.stop or 0))
        worst: dict[tuple[str, str], Position] = {}
        for p in crossed:  # a coin held by several rules or days: its worst once
            worst.setdefault((p.symbol, p.side), p)
        coins = list(worst.values())
        named = ", ".join(
            f"{p.symbol} {p.side} {pct(p.adverse)} vs {pct(p.stop)}" for p in coins[:SHOWN]
        )
        more = f" +{len(coins) - SHOWN} more" if len(coins) > SHOWN else ""
        lines.append(
            f"Stop crossed since entry ({len(crossed)} positions, {len(coins)} coins): "
            f"{named}{more}"
        )
    counts = []
    for source, name in (("forward", "forward"), ("candidate", "candidates")):
        held = [p for p in positions if p.source == source]
        if held:
            marked = [p.now_return for p in held if p.now_return is not None]
            mean = f" mean {pct(float(np.mean(marked)))}" if marked else ""
            counts.append(f"{name} {len(held)}{mean}")
    lines.append("Open: " + ", ".join(counts))
    return "\n".join(lines)


def daily_section(
    warehouse: Path, now: datetime, signals_dir: Path, candidates_dir: Path
) -> str | None:
    positions = forward_positions(signals_dir / "log", now) + candidate_positions(
        candidates_dir, now
    )
    if not positions:
        return None
    from research import engine

    with engine.connect(warehouse) as con:
        prices = read_prices(con, positions)
    prices_to = mark(positions, prices)
    return section(positions, now, prices_to)


def block(warehouse: Path, now: datetime, signals_dir: Path, candidates_dir: Path) -> str | None:
    """daily_section, a failure reported as the block: the morning message still goes out."""
    try:
        return daily_section(warehouse, now, signals_dir, candidates_dir)
    except Exception as error:  # reported in the message, not swallowed
        traceback.print_exc()
        return f"⏰ OPEN failed: {type(error).__name__}: {error}"
