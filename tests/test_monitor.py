"""Monitoring of the paper test and the candidates: calibration, drift, lag, missed days,
alert thresholds and their transitions, and the morning message's line."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from research import config
from research.grammar import Condition, Rule
from signals import monitor, screener

NOW = datetime(2026, 12, 20, 0, 20, tzinfo=UTC)
TODAY = NOW.date()


# --- statistics -----------------------------------------------------------------------


@pytest.fixture(autouse=True)
def no_event_calendar(monkeypatch: pytest.MonkeyPatch) -> None:
    """The morning runs here have no calendar or BTC marts: those blocks are not under test."""
    monkeypatch.setattr("signals.events.daily_section", lambda w, now, c, log: None)
    monkeypatch.setattr("signals.btc.daily_section", lambda w, now: None)


def test_compare_counts_days_outside_the_reference_tails() -> None:
    reference = np.linspace(0.0, 1.0, 1001)
    same = monitor.compare(np.linspace(0.05, 0.95, 20), reference)
    assert same["out_share"] == 0.0 and same["psi"] < 0.1 and same["ks"] < 0.1
    shifted = np.r_[np.full(3, 2.0), np.linspace(0.1, 0.9, 17)]
    moved = monitor.compare(shifted, reference)
    assert moved["out_share"] == pytest.approx(0.15)
    assert moved["live_days"] == 20 and moved["reference_days"] == 1001
    assert monitor.compare(np.full(20, 5.0), reference)["ks"] == 1.0


def test_compare_needs_values_on_both_sides() -> None:
    empty = monitor.compare(np.array([np.nan]), np.linspace(0, 1, 100))
    assert empty["live_days"] == 0 and empty["out_share"] is None


# --- forward test ---------------------------------------------------------------------


def forward_log(
    nets: list[float], open_exits: tuple[datetime, ...] = (), missed: tuple[int, ...] = ()
) -> pd.DataFrame:
    start = date(2026, 11, 1)
    rows = [
        {
            "decision_date": start + timedelta(days=i), "version": "fwd_v", "status": "trade",
            "score": 0.02 + i / 1000, "outcome_status": "closed", "net_return": net,
            "planned_exit_time": None, "model_sha256": "sha",
        }
        for i, net in enumerate(nets)
    ]  # fmt: skip
    rows += [
        {
            "decision_date": exit_ - timedelta(days=14), "version": "fwd_v", "status": "trade",
            "score": 0.01, "outcome_status": "open", "net_return": None,
            "planned_exit_time": exit_, "model_sha256": "sha",
        }
        for exit_ in open_exits
    ]  # fmt: skip
    rows += [
        {
            "decision_date": TODAY - timedelta(days=k), "version": "fwd_v", "status": "missed",
            "score": None, "outcome_status": None, "net_return": None,
            "planned_exit_time": None, "model_sha256": None,
        }
        for k in missed  # days before today
    ]  # fmt: skip
    return pd.DataFrame(rows)


def losing(n: int) -> list[float]:
    return [-0.02 + (0.004 if i % 2 else -0.004) for i in range(n)]


def kinds(found: list[monitor.Alert]) -> list[str]:
    return [a.key for a in found]


def test_forward_alert_needs_30_closed_and_the_interval_below_zero() -> None:
    (s,) = monitor.forward_subjects(forward_log(losing(30)), NOW)
    assert s["closed"] == 30 and s["realized"] == pytest.approx(-0.02)
    assert s["ci_high"] < 0 and s["spearman"] is not None
    assert kinds(monitor.alerts([s], [], None, [], TODAY)) == ["calibration:forward:fwd_v"]
    (few,) = monitor.forward_subjects(forward_log(losing(29)), NOW)
    assert monitor.alerts([few], [], None, [], TODAY) == []
    noisy = [-0.02 + (0.2 if i % 2 else -0.2) for i in range(40)]
    (wide,) = monitor.forward_subjects(forward_log(noisy), NOW)
    assert wide["ci_high"] > 0 and monitor.alerts([wide], [], None, [], TODAY) == []
    near = [-0.004 + (0.02 if i % 2 else -0.02) for i in range(40)]
    (edge,) = monitor.forward_subjects(forward_log(near), NOW)
    assert 0 < edge["ci_high"] < 0.01 and monitor.alerts([edge], [], None, [], TODAY) == []


def test_forward_outcomes_late_after_4_days_and_missed_days() -> None:
    exits = [NOW - timedelta(days=4, hours=1), NOW - timedelta(days=3, hours=23)]
    (s,) = monitor.forward_subjects(forward_log([], tuple(exits), missed=(0, 1, 8)), NOW)
    assert s["open"] == 2 and s["overdue"] == 1
    assert s["oldest_overdue_exit"] == "2026-12-15"
    assert s["missed_days"] == 3 and s["missed_recent"] == 2 and s["last_missed"] == "2026-12-20"
    assert kinds(monitor.alerts([s], [], None, [], TODAY)) == ["lag:forward:fwd_v"]


# --- candidates -----------------------------------------------------------------------


def candidate_status(day_nets: list[float], expected: float | None = 0.05) -> dict:
    """One closed entry per day, two coins on the first day."""
    entries = []
    for i, net in enumerate(day_nets):
        day = date(2026, 9, 1) + timedelta(days=i)
        coins = 2 if i == 0 else 1
        for c in range(coins):
            entries.append(
                {
                    "decision_date": day.isoformat(), "hash": "h1", "symbol": f"C{c}USDT",
                    "side": "long", "horizon_days": 7, "p_edge": 0.99, "p_hit": 0.6,
                    "expected_net": expected, "closed": True, "net": net, "mae": -0.05,
                    "mfe": 0.05,
                }
            )  # fmt: skip
    rule = {"hash": "h1", "text": "fa > q90 -> long 7d"}
    return {"as_of": TODAY.isoformat(), "rules": [rule], "entries": entries}


def test_candidate_alert_on_closed_days_and_t_below_minus_2() -> None:
    nets = [0.0 + (0.01 if i % 2 else -0.01) for i in range(20)]
    (s,) = monitor.candidate_subjects(candidate_status(nets), [], NOW)
    assert s["closed"] == 21 and s["closed_days"] == 20  # the day is the unit
    assert s["predicted"] == pytest.approx(0.05) and s["realized"] == pytest.approx(0.0)
    assert s["t_stat"] < -2
    assert kinds(monitor.alerts([s], [], None, [], TODAY)) == ["calibration:candidate:h1"]
    (few,) = monitor.candidate_subjects(candidate_status(nets[:19]), [], NOW)
    assert monitor.alerts([few], [], None, [], TODAY) == []
    short = [0.048 + (0.01 if i % 2 else -0.01) for i in range(20)]
    (mild,) = monitor.candidate_subjects(candidate_status(short), [], NOW)
    assert -2 < mild["t_stat"] < -0.5 and monitor.alerts([mild], [], None, [], TODAY) == []
    good = [0.05 + (0.01 if i % 2 else -0.01) for i in range(20)]
    (fine,) = monitor.candidate_subjects(candidate_status(good), [], NOW)
    assert monitor.alerts([fine], [], None, [], TODAY) == []


def test_entries_without_an_expected_net_are_not_calibrated() -> None:
    (s,) = monitor.candidate_subjects(candidate_status([0.0] * 25, expected=None), [], NOW)
    assert s["closed_days"] == 25 and s["t_stat"] is None and s["predicted"] is None
    assert monitor.alerts([s], [], None, [], TODAY) == []


def test_open_candidate_entries_late_and_missed_log_days() -> None:
    status = candidate_status([])
    day = TODAY - timedelta(days=12)  # exit day - 5 at 01:00: late
    status["entries"] = [
        {"decision_date": day.isoformat(), "hash": "h1", "symbol": "AUSDT", "side": "long",
         "horizon_days": 7, "p_edge": 0.9, "p_hit": 0.6, "expected_net": 0.05,
         "closed": False, "net": None, "mae": None, "mfe": None},
        {"decision_date": (day + timedelta(days=2)).isoformat(), "hash": "h1",
         "symbol": "BUSDT", "side": "long", "horizon_days": 7, "p_edge": 0.9, "p_hit": 0.6,
         "expected_net": 0.05, "closed": False, "net": None, "mae": None, "mfe": None},
    ]  # fmt: skip
    documents = [
        {"decision_date": "2026-12-01", "rules": [{"hash": "h1", "status": "missed"}]},
        {"decision_date": "2026-12-18", "rules": [{"hash": "h1", "status": "missed"}]},
        {"decision_date": "2026-12-19", "rules": [{"hash": "h1", "status": "no_entries"}]},
    ]
    (s,) = monitor.candidate_subjects(status, documents, NOW)
    assert s["open"] == 2 and s["overdue"] == 1 and s["oldest_overdue_exit"] == "2026-12-15"
    assert s["missed_days"] == 2 and s["missed_recent"] == 1
    missed = monitor.candidate_missed_days(documents)
    found = monitor.alerts([s], [], None, missed, TODAY)
    assert kinds(found) == ["lag:candidate:h1", "missed:candidate:2026-12-18"]
    assert found[1].event and "before the entry (01:00 UTC)" in found[1].text


# --- drift ----------------------------------------------------------------------------


def drift_row(live_days: int, out_share: float, feature: str = "fa") -> dict:
    return {
        "stream": "candidate", "subject": "h1", "subject_text": "rule", "feature": feature,
        "reference": "discovery", "live_days": live_days, "reference_days": 300,
        "out_share": out_share, "psi": 0.5, "ks": 0.3,
    }  # fmt: skip


def test_drift_alert_needs_20_days_100_reference_days_and_15_percent_outside() -> None:
    assert kinds(monitor.alerts([], [drift_row(20, 0.15)], None, [], TODAY)) == [
        "drift:candidate:h1:fa"
    ]
    assert monitor.alerts([], [drift_row(19, 0.5)], None, [], TODAY) == []
    assert monitor.alerts([], [drift_row(20, 0.10)], None, [], TODAY) == []
    small = drift_row(20, 0.5) | {"reference_days": 99}  # p1-p99 of few days: min and max
    assert monitor.alerts([], [small], None, [], TODAY) == []
    both = [drift_row(20, 0.2), drift_row(20, 0.3) | {"reference": "validation"}]
    (alert,) = monitor.alerts([], both, None, [], TODAY)  # one per feature, the worse one
    assert "validation on 30% of 20 days" in alert.text


def features_panel() -> pd.DataFrame:
    """fa ~ N(0, 1) for 3 members a day from 2019-07-01; market features ~ N(0, 1), the
    same for every member of a day."""
    rng = np.random.default_rng(1)
    dates = pd.date_range("2019-07-01", "2026-12-19", freq="D")
    frame = pd.DataFrame(
        {
            "decision_date": np.repeat(dates, 3),
            "symbol": np.tile(["AUSDT", "BUSDT", "CUSDT"], len(dates)),
            "turnover_rank": np.tile([1, 2, 3], len(dates)),
        }
    )
    frame["fa"] = rng.normal(size=len(frame))
    for name in config.MARKET_FEATURES:
        frame[name] = np.repeat(rng.normal(size=len(dates)), 3)
    return frame


def test_candidate_drift_compares_entry_days_with_the_rules_own_history() -> None:
    features = features_panel()
    live = pd.date_range("2026-11-20", "2026-12-19", freq="D")
    on_live = features["decision_date"].isin(list(live))
    features.loc[on_live & (features["symbol"] == "AUSDT"), "fa"] = 9
    features.loc[on_live, config.MARKET_FEATURES] = 0.0  # the market as usual
    rule = Rule((Condition("fa", 0.9),), "long", 7)
    status = {"rules": [{"hash": rule.hash, "text": rule.text, "definition": rule.definition()}]}
    documents = [
        {"decision_date": d.date().isoformat(), "rules": [{"hash": rule.hash, "status": s}]}
        for d, s in zip(live, ["entries"] * 25 + ["no_entries"] * 5, strict=True)
    ]
    rows = pd.DataFrame(monitor.candidate_drift(features, status, documents))
    assert rows["feature"].tolist() == ["fa", *config.MARKET_FEATURES]
    assert set(rows["reference"]) == {"history 2020-01-01..2025-06-30"}
    assert set(rows["live_days"]) == {25}
    fa = rows.iloc[0]
    assert fa["out_share"] == 1.0
    # the reference is the days it fired (fa above the 90th percentile), not every day
    days = (date(2025, 7, 1) - date(2020, 1, 1)).days
    assert 0.15 * days < fa["reference_days"] < 0.5 * days
    assert (rows["out_share"].iloc[1:] == 0.0).all()


def test_forward_drift_reads_the_training_window_of_the_deciding_model() -> None:
    features = features_panel()
    log = forward_log([0.01] * 3)
    log["decision_date"] = pd.to_datetime(["2026-12-01", "2026-12-02", "2026-12-03"])
    windows = {"sha": (date(2020, 2, 1), date(2026, 11, 9))}
    rows = monitor.forward_drift(features, log, windows)
    assert [r["feature"] for r in rows] == config.MARKET_FEATURES
    row = rows[0]
    assert row["live_days"] == 3 and row["reference"] == "training 2020-02-01..2026-11-09"
    assert row["reference_days"] == (date(2026, 11, 9) - date(2020, 2, 1)).days + 1
    assert monitor.forward_drift(features, log, {}) == []  # an unknown model: nothing


# --- labels, transitions and the line --------------------------------------------------


def test_rows_in_alert_are_marked_for_the_dashboard() -> None:
    (s,) = monitor.forward_subjects(forward_log(losing(30), (NOW - timedelta(days=5),)), NOW)
    rows = [drift_row(20, 0.5), drift_row(20, 0.0, feature="fb")]
    monitor.annotate([s], rows, monitor.alerts([s], rows, None, [], TODAY))
    assert s["alerts"] == "calibration,lag"
    assert [r["is_alert"] for r in rows] == [True, False]


def test_labels_late_after_4_days() -> None:
    assert monitor.alerts([], [], TODAY - timedelta(days=4), [], TODAY) == []
    (late,) = monitor.alerts([], [], TODAY - timedelta(days=5), [], TODAY)
    assert late.key == "lag:labels"


def test_backup_late_after_2_days_or_never_recorded() -> None:
    assert monitor.alerts([], [], None, [], TODAY, TODAY - timedelta(days=2)) == []
    (late,) = monitor.alerts([], [], None, [], TODAY, TODAY - timedelta(days=3))
    assert late.key == "lag:backup" and "last clean one 2026-12-17" in late.text
    (never,) = monitor.alerts([], [], None, [], TODAY, date.min)
    assert never.key == "lag:backup" and "none recorded" in never.text


def test_an_alert_is_told_when_it_appears_and_when_it_clears() -> None:
    a = monitor.Alert("lag:labels", "labels late")
    e = monitor.Alert("missed:candidate:2026-12-18", "missed", event=True)
    messages, state = monitor.transition({}, [a, e])
    assert len(messages) == 1 and messages[0].startswith("🚨 MONITOR")
    assert "• labels late" in messages[0] and "• missed" in messages[0]
    assert monitor.transition(state, [a, e]) == ([], state)
    messages, cleared = monitor.transition(state, [])
    assert messages == ["✅ MONITOR - cleared\n• labels late"]
    assert cleared == {"active": {}, "events": ["missed:candidate:2026-12-18"]}
    assert monitor.transition(cleared, [e])[0] == []  # an event is told once


def test_line_shows_counts_drift_progress_and_alerts() -> None:
    (fwd,) = monitor.forward_subjects(forward_log([0.01, 0.03], missed=(1,)), NOW)
    (cand,) = monitor.candidate_subjects(candidate_status([0.02]), [], NOW)
    text = monitor.line([fwd, cand], [drift_row(4, 0.0)], [], TODAY - timedelta(days=2))
    assert text == (
        "📊 MONITOR: forward v 2 closed +2.0% (score +2.1%) · candidates 1 closed days +2.0% "
        "(expected +5.0%) · drift n/a (4/20 days) · outcomes on time · labels to 2026-12-18 "
        "· missed 1 fwd / 0 cand · no alerts"
    )
    alert = monitor.Alert("drift:candidate:h1:fa", "x")
    busy = monitor.line([fwd], [drift_row(20, 0.5)], [alert], None)
    assert "drift 1" in busy and "⚠️ 1 alert(s)" in busy


# --- the morning message --------------------------------------------------------------


def screener_args(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[list[str], list]:
    sent: list[str] = []
    monkeypatch.setattr("signals.notify.send", sent.append)
    panel = pd.DataFrame([{"decision_date": pd.Timestamp(TODAY), "symbol": "BTCUSDT",
                           "turnover_rank": 1, "funding_1d": 0.0001, "funding_z_30d": 0.0,
                           "oi_chg_1d": 0.0, "oi_chg_7d": 0.0, "ret_7d": 0.0,
                           "top_position_ls": 1.0, "global_ls": 1.0,
                           "rank_top_position_ls": 0.0, "rank_global_ls": 0.0,
                           "btc_close_to_sma50": 0.1, "btc_ret_7d": 0.0,
                           "breadth_above_sma20": 0.5}])  # fmt: skip
    monkeypatch.setattr(screener, "read_today", lambda w, d: panel)
    (tmp_path / "signals" / "log").mkdir(parents=True)
    args = ["--out-dir", str(tmp_path / "out"), "--warehouse", str(tmp_path / "w.duckdb")]
    args += ["--candidates-dir", str(tmp_path / "candidates")]
    args += ["--signals-dir", str(tmp_path / "signals")]
    return args, sent


def test_the_morning_message_carries_the_line_then_the_alerts_follow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, sent = screener_args(tmp_path, monkeypatch)
    state = {"active": {"lag:labels": "labels late"}, "events": []}
    report = monitor.Report("📊 MONITOR: line", ["🚨 MONITOR - time to act\n• x"], state)
    monkeypatch.setattr(monitor, "daily", lambda *a: report)
    assert screener.main(args, clock=lambda: NOW) == 0
    assert sent[0].startswith("📊 MONITOR: line\n\n🔎 CONTEXT")
    assert sent[1:] == ["🚨 MONITOR - time to act\n• x"]
    saved = json.loads((tmp_path / "signals" / "monitor" / "state.json").read_bytes())
    assert saved == state


def test_a_failing_monitor_is_reported_and_keeps_its_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    args, sent = screener_args(tmp_path, monkeypatch)

    def broken(*_: object) -> monitor.Report:
        raise RuntimeError("warehouse is busy")

    monkeypatch.setattr(monitor, "daily", broken)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "scheduled__2026-12-04T00:07:00+00:00")
    assert screener.main(args, clock=lambda: NOW) == 0
    assert len(sent) == 2  # the morning message first, then the alert
    assert sent[0].startswith("📊 MONITOR failed: RuntimeError: warehouse is busy\n\n🔎")
    assert sent[1] == (
        "❌ crypto_pipeline: screener - MONITOR failed\n"
        "run scheduled__2026-12-04T00:07:00+00:00\n"
        "RuntimeError: warehouse is busy\n"
        "the morning message went out without it; the alert state is kept"
    )
    assert not (tmp_path / "signals" / "monitor" / "state.json").exists()
    # The message is sent once: a second run the same day sends neither again.
    assert screener.main([*args, "--nothing-new-exit-code", "99"], clock=lambda: NOW) == 99
    assert len(sent) == 2


def test_the_line_shows_the_disk_and_the_warehouse_size(tmp_path: Path) -> None:
    warehouse = tmp_path / "w.duckdb"
    warehouse.write_bytes(b"x" * 2_000_000)
    text = monitor.storage_text(warehouse)
    assert text is not None and text.startswith("disk ") and text.endswith("dwh 0.0 GB")
    assert monitor.storage_text(tmp_path / "missing.duckdb") is None
    line = monitor.line([], [], [], None, "disk 97 GB free, dwh 14.4 GB")
    assert line.endswith(" · disk 97 GB free, dwh 14.4 GB · no alerts")
