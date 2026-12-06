"""The OPEN block of the morning message (signals/positions.py)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from signals import positions

NOW = datetime(2026, 12, 14, 0, 20, tzinfo=UTC)


def forward_log(signals_dir: Path) -> None:
    log = signals_dir / "log"
    log.mkdir(parents=True)
    for day, symbol, side, stop in (
        ("2026-11-30", "AAAUSDT", "long", None),  # exits today 01:00
        ("2026-12-01", "BBBUSDT", "short", 0.15),  # exits tomorrow, risk version
        ("2026-11-29", "OLDUSDT", "long", None),  # exited yesterday: not held
    ):
        entry = datetime.fromisoformat(f"{day}T01:00:00+00:00")
        document = {
            "decision_date": day,
            "entry_time": entry.isoformat(),
            "decisions": [
                {"version": "fwd_lgbm_hedged_risk_h14" if stop else "fwd_lgbm_hedged_h14",
                 "status": "trade", "symbol": symbol, "side": side,
                 "exit_time": (entry + timedelta(days=14)).isoformat(), "stop_loss": stop,
                 "hedge_symbol": "BTCUSDT", "hedge_side": "short" if side == "long" else "long",
                 "hedge_ratio": 1.0},
                {"version": "fwd_lgbm_hedged_h14", "status": "no_trade"},
            ],
        }  # fmt: skip
        (log / f"{day}.json").write_text(json.dumps(document), encoding="utf-8")


def candidates(candidates_dir: Path) -> None:
    candidates_dir.mkdir(parents=True)
    registry = {"hash": "h1", "text": "x < q20 -> long 7d", "history": {"mae_p10": -0.2}}
    (candidates_dir / "registry.jsonl").write_text(json.dumps(registry) + "\n", encoding="utf-8")
    entries = [
        {"decision_date": "2026-12-07", "hash": "h1", "symbol": s, "side": "long",
         "horizon_days": 7, "closed": False} for s in ("CCCUSDT", "DDDUSDT")
    ] + [{"decision_date": "2026-12-01", "hash": "h1", "symbol": "EEEUSDT", "side": "long",
          "horizon_days": 7, "closed": False}]  # fmt: skip
    (candidates_dir / "status.json").write_text(json.dumps({"entries": entries}), encoding="utf-8")


def candles() -> pd.DataFrame:
    """Hourly candles from 2026-11-29 01:00 to NOW - 20 min: every coin opens at 100 and
    closes the last hour at its final price; one hour's low or high is its worst."""
    final = {"AAAUSDT": 110.0, "BBBUSDT": 95.0, "BTCUSDT": 104.0, "CCCUSDT": 70.0, "DDDUSDT": 101.0}
    worst = {"AAAUSDT": 98.0, "BBBUSDT": 118.0, "BTCUSDT": 99.0, "CCCUSDT": 65.0, "DDDUSDT": 99.0}
    hours = pd.date_range("2026-11-29 01:00", "2026-12-13 23:00", freq="h", tz="UTC")
    rows = []
    for symbol, last in final.items():
        for i, t in enumerate(hours):
            close = last if i == len(hours) - 1 else 100.0
            low = worst[symbol] if i == 100 and worst[symbol] < 100 else min(100.0, close)
            high = worst[symbol] if i == 100 and worst[symbol] > 100 else max(100.0, close)
            rows.append((symbol, t, 100.0, high, low, close))
    return pd.DataFrame(
        rows,
        columns=["symbol", "open_time", "open_price", "high_price", "low_price", "close_price"],
    )


def test_the_block_names_exits_stops_and_what_is_open(tmp_path: Path) -> None:
    signals_dir, candidates_dir = tmp_path / "signals", tmp_path / "signals" / "candidates"
    forward_log(signals_dir)
    candidates(candidates_dir)
    held = positions.forward_positions(signals_dir / "log", NOW) + positions.candidate_positions(
        candidates_dir, NOW
    )
    assert sorted(p.symbol for p in held) == ["AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT"]
    prices_to = positions.mark(held, candles())
    text = positions.section(held, NOW, prices_to)
    assert text is not None
    assert text.splitlines() == [
        "⏰ OPEN - paper positions, prices to 00:00 UTC, before costs and funding",
        # long +10 %, its BTC short loses 4 %: +6 %
        "Exit today 01:00 UTC: forward h14 LONG AAAUSDT + SHORT BTCUSDT x1.00 +6.0%; candidates "
        "LONG 2 coins of 1 rule(s), mean -14.5% (best DDDUSDT +1.0%, worst CCCUSDT -30.0%)",
        "Exit tomorrow 01:00 UTC: forward risk_h14 SHORT BBBUSDT + LONG BTCUSDT x1.00 +9.0%",
        # BBB rose to 118 against the short (-18 % < -15 %); CCC closes at 70 (-30 % < -20 %),
        # its low of 65 came before its entry
        "Stop crossed since entry (2 positions, 2 coins): CCCUSDT long -30.0% vs -20.0%, "
        "BBBUSDT short -18.0% vs -15.0%",
        "Open: forward 2 mean +7.5%, candidates 2 mean -14.5%",
    ]


def test_candidates_exiting_together_are_summed_up(tmp_path: Path) -> None:
    candidates_dir = tmp_path / "candidates"
    candidates(candidates_dir)
    now = datetime(2026, 12, 13, 0, 20, tzinfo=UTC)  # the 12-07 entries exit tomorrow
    held = positions.candidate_positions(candidates_dir, now)
    positions.mark(held, candles())
    text = positions.section(held, now, None)
    assert text is not None
    assert text.splitlines()[1] == (
        "Exit tomorrow 01:00 UTC: candidates LONG 2 coins of 1 rule(s), mean -14.5% "
        "(best DDDUSDT +1.0%, worst CCCUSDT -30.0%)"
    )


def test_nothing_held_no_block(tmp_path: Path) -> None:
    assert positions.daily_section(tmp_path / "w.duckdb", NOW, tmp_path, tmp_path) is None


def test_daily_section_reads_the_hourly_candles(tmp_path: Path) -> None:
    signals_dir = tmp_path / "signals"
    forward_log(signals_dir)
    warehouse = tmp_path / "w.duckdb"
    with duckdb.connect(str(warehouse)) as con:
        con.execute("create schema staging")
        con.register("rows", candles())
        con.execute("create table staging.int_um__klines_1h as select * from rows")
    text = positions.daily_section(warehouse, NOW, signals_dir, tmp_path / "none")
    assert text is not None and "AAAUSDT + SHORT BTCUSDT x1.00 +6.0%" in text


def test_a_failure_is_the_block(tmp_path: Path) -> None:
    signals_dir = tmp_path / "signals"
    forward_log(signals_dir)
    text = positions.block(tmp_path / "missing.duckdb", NOW, signals_dir, tmp_path)
    assert text is not None and text.startswith("⏰ OPEN failed: ")


def test_a_coin_of_several_rules_crosses_its_stop_once_in_the_line() -> None:
    entry = datetime(2026, 12, 7, 1, tzinfo=UTC)
    held = [
        positions.Position(
            "candidate", rule, "XUSDT", "long", entry, entry + timedelta(days=7), stop
        )
        for rule, stop in (("a", -0.2), ("b", -0.25))
    ]
    for p in held:
        p.adverse, p.now_return = -0.5, -0.4
    text = positions.section(held, NOW, None)
    assert text is not None
    assert "Stop crossed since entry (2 positions, 1 coins): XUSDT long -50.0% vs -20.0%\n" in text
