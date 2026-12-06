"""Smoke tests of the Streamlit page: the script runs headless on a test export
(streamlit.testing), so a broken view fails here and not in the browser."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from tests.factories import (
    EXPORT_ID,
    _check,
    make_btc_risk_rows,
    make_btc_rows,
    make_mart_rows,
    write_mart_export,
)

APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")


def run_app(marts_dir: Path, monkeypatch: pytest.MonkeyPatch) -> AppTest:
    monkeypatch.setenv("MARTS_DIR", str(marts_dir))
    app = AppTest.from_file(APP, default_timeout=60)
    app.run()
    assert not app.exception, [e.message for e in app.exception]
    return app


def all_text(app: AppTest) -> str:
    parts = [m.value for m in app.markdown] + [c.value for c in app.caption]
    parts += (
        [e.value for e in app.info] + [e.value for e in app.warning] + [e.value for e in app.error]
    )
    return "\n".join(str(p) for p in parts)


def test_page_shows_the_export_and_every_tab(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    text = all_text(app)
    assert "Data as of **2026-11-24 08:00 UTC**" in text
    assert EXPORT_ID in text
    assert not app.warning  # fresh export
    labels = ["Pumps", "Profile ±24 h", "Data quality", "Signals (paper test)", "Candidates"]
    labels += ["Monitor", "Events", "BTC"]
    assert [t.label for t in app.tabs] == labels
    assert app.metric[0].label == "Events" and app.metric[0].value == "4"
    assert "Checks that need a look" in [s.value for s in app.subheader]


def test_a_check_gone_from_the_project_is_not_a_problem_of_the_newest_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows()
    gone = _check("b1", "2026-11-23 21:08", "build", "gone_check", "fail", is_latest=True)
    rows["dq_check_results"].append(gone)
    write_mart_export(tmp_path, rows=rows, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    frames = [d.value for d in app.dataframe if "check_label" in d.value.columns]
    problems, everything = frames  # checks that need a look, then all checks
    assert "gone_check" not in problems["check_label"].tolist()
    assert "accepted_values_interval" in problems["check_label"].tolist()
    assert "gone_check" in everything["check_label"].tolist()  # still listed under all checks


def test_tables_show_a_dash_for_missing_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert app.dataframe and {d.proto.placeholder for d in app.dataframe} == {"–"}


def test_filters_change_the_events(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    app.radio(key="pumps_scope").set_value("multi_coin").run()
    assert not app.exception
    assert app.metric[0].value == "2"
    assert app.metric[1].value == "1"  # one market move, one day
    assert set(app.dataframe[0].value["scope_label"]) == {"Market move (2+ coins)"}


def test_every_profile_metric_renders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    options = next(s for s in app.selectbox if s.label == "Metric").options
    assert len(options) == 3
    for option in options:
        next(s for s in app.selectbox if s.label == "Metric").set_value(option).run()
        assert not app.exception, option


def test_old_export_is_flagged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC) - timedelta(hours=5))
    app = run_app(tmp_path, monkeypatch)
    assert "The export is 5 hours old" in app.warning[0].value


def test_export_without_coverage_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rows = make_mart_rows()
    del rows["dq_data_coverage"]
    write_mart_export(tmp_path, exported_at=datetime.now(UTC), rows=rows)
    text = all_text(run_app(tmp_path, monkeypatch))
    assert "Data as of **unknown**" in text
    assert "predates the coverage table" in text


def test_no_export_yet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = run_app(tmp_path, monkeypatch)
    assert "No complete export" in app.info[0].value
    assert not app.tabs


def test_broken_export_is_an_error_not_a_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows()
    del rows["fct_pump_events"]
    write_mart_export(tmp_path, rows=rows)
    app = run_app(tmp_path, monkeypatch)
    assert "no table fct_pump_events" in app.error[0].value
    assert not app.tabs


def test_signals_tab_shows_results_and_decisions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows()
    rows["fct_signal_log"] = [
        {"decision_date": date(2026, 11, 29), "version": "fwd_lgbm_hedged_h14", "status": "trade",
         "symbol": "C1USDT", "side": "long", "hedge_symbol": "BTCUSDT", "hedge_side": "short",
         "hedge_ratio": 0.9, "outcome_status": "open"},
        {"decision_date": date(2026, 11, 29), "version": "fwd_lgbm_hedged_risk_h14",
         "status": "no_trade", "reason": "max_open"},
    ]  # fmt: skip
    rows["mart_signal_performance"] = [
        {"version": "fwd_lgbm_hedged_h14", "days_logged": 1, "trades": 1, "open_trades": 1,
         "closed_trades": 0, "days_running": 1, "criteria_met": False},
    ]  # fmt: skip
    write_mart_export(tmp_path, exported_at=datetime.now(UTC), rows=rows)
    app = run_app(tmp_path, monkeypatch)
    assert not app.exception
    frames = [d.value for d in app.dataframe]
    performance = next(f for f in frames if "criteria_met" in f)
    log = next(f for f in frames if "outcome_status" in f)
    assert performance["version"].tolist() == ["fwd_lgbm_hedged_h14"]
    assert log["reason"].tolist() == ["", "max_open"]


def test_candidates_tab_shows_the_funnel_candidates_and_calibration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows()
    rows["mart_hypothesis_funnel"] = [
        {"step": 1, "stage": "grammar", "kind": "-", "rules": 15872, "engine_run_id": "r"},
        {"step": 6, "stage": "gate 5 one per bet", "kind": "filter", "rules": 6,
         "engine_run_id": "r"},
    ]  # fmt: skip
    rows["mart_candidate_status"] = [
        {"rule_hash": "h1", "rule_text": "breadth_above_sma20 < q10 -> long 7d",
         "state": "candidate", "registered_on": date(2026, 11, 29), "post_p_edge": 0.997},
    ]  # fmt: skip
    rows["fct_candidate_entries"] = [
        {"decision_date": date(2026, 11, 30), "rule_hash": "h1", "symbol": "C1USDT",
         "rule_text": "breadth_above_sma20 < q10 -> long 7d", "side": "long",
         "horizon_days": 7, "p_hit": 0.58, "is_closed": False},
    ]  # fmt: skip
    rows["mart_candidate_calibration"] = []
    write_mart_export(tmp_path, exported_at=datetime.now(UTC), rows=rows)
    app = run_app(tmp_path, monkeypatch)
    assert not app.exception
    frames = [d.value for d in app.dataframe]
    funnel = next(f for f in frames if "stage" in f)
    assert funnel["rules"].tolist() == [15872, 6]
    status = next(f for f in frames if "state" in f)
    assert status["rule_text"].tolist() == ["breadth_above_sma20 < q10 -> long 7d"]
    assert any("symbol" in f and "C1USDT" in f["symbol"].tolist() for f in frames)
    assert any("No closed entry yet" in i.value for i in app.info)


def test_monitor_tab_shows_alerts_calibration_and_drift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows()
    rows["mart_monitor_subjects"] = [
        {"as_of": date(2026, 12, 20), "stream": "forward", "subject": "fwd_v",
         "subject_text": "fwd_v", "closed_entries": 31, "closed_days": 31,
         "realized_net": -0.02, "ci_high": -0.004, "overdue_entries": 0,
         "alerts": "calibration"},
    ]  # fmt: skip
    rows["mart_monitor_drift"] = [
        {"stream": "candidate", "subject": "h1", "subject_text": "fa > q90 -> long 7d",
         "feature": "fa", "reference": "history", "live_days": 3, "reference_days": 200,
         "out_share": 0.0, "is_alert": False},
    ]  # fmt: skip
    rows["mart_monitor_alerts"] = [
        {"as_of": date(2026, 12, 20), "alert_key": "calibration:forward:fwd_v",
         "alert_kind": "calibration", "alert_text": "fwd_v: the version loses",
         "is_event": False},
    ]  # fmt: skip
    write_mart_export(tmp_path, exported_at=datetime.now(UTC), rows=rows)
    app = run_app(tmp_path, monkeypatch)
    assert "calibration: fwd_v: the version loses" in [w.value for w in app.warning]
    frames = [d.value for d in app.dataframe]
    assert any("realized_net" in f and f["subject"].tolist() == ["fwd_v"] for f in frames)
    assert any("out_share" in f and f["feature"].tolist() == ["fa"] for f in frames)


def test_monitor_tab_of_an_export_before_the_monitor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert "This export has no monitor tables yet." in [i.value for i in app.info]


def test_candidates_tab_of_an_export_before_the_engine(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert "This export has no hypothesis-engine tables yet." in [i.value for i in app.info]


def test_signals_tab_of_an_export_before_the_forward_test(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert "This export has no forward-test tables yet." in [i.value for i in app.info]


def test_events_tab_shows_the_calendar_summary_path_and_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime.now(UTC)
    rows = make_mart_rows()
    rows["fct_market_events"] = [
        {"event_id": "FOMC-past", "event_type": "FOMC", "event_time_utc": now - timedelta(30),
         "outcome_text": "cut 25bp to 3.75%", "dgs2_change_bp": -7, "yield_group": "yields_down",
         "decision_group": "cut"},
        {"event_id": "CPI-next", "event_type": "CPI", "event_time_utc": now + timedelta(3)},
    ]  # fmt: skip
    rows["fct_market_event_windows"] = [
        {"event_id": "FOMC-past", "symbol": "BTCUSDT", "window_kind": "event", "ret_24h": -0.02}
    ]
    rows["fct_market_event_path"] = [
        {"event_id": "FOMC-past", "symbol": "BTCUSDT", "offset_hours": h, "ret_from_anchor": r}
        for h, r in ((-1, 0.01), (0, 0.0), (1, -0.01))
    ]
    rows["mart_market_event_summary"] = [
        {"event_type": "FOMC", "grouping": g, "group_value": v, "symbol": "BTCUSDT",
         "n_events": 56, "ratio_abs_ret_4h": 2.5, "ret_24h": -0.001}
        for g, v in (("all", "all"), ("yields", "yields_down"), ("decision", "cut"))
    ]  # fmt: skip
    write_mart_export(tmp_path, rows=rows, exported_at=now)
    app = run_app(tmp_path, monkeypatch)
    frames = [d.value for d in app.dataframe]
    upcoming = next(f for f in frames if "event_type" in f.columns and "detail" in f.columns)
    assert upcoming["event_type"].tolist() == ["US CPI"]
    summary = next(f for f in frames if "ratio_abs_ret_4h" in f.columns)
    assert summary["group_value"].tolist() == ["all events"]  # split by "all" first
    history = next(f for f in frames if "outcome_text" in f.columns)
    assert history["outcome_text"].tolist() == ["cut 25bp to 3.75%"]
    assert history["ret_24h"].tolist() == [-0.02]


def test_events_tab_of_an_export_before_the_calendar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert "This export has no event tables yet." in [i.value for i in app.info]


def test_btc_tab_shows_the_state_the_situation_and_leverage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows() | make_btc_rows()
    write_mart_export(tmp_path, rows=rows, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert [t.label for t in app.tabs][-1] == "BTC"
    assert any(m.label == "BTC" and m.value == "90,039" for m in app.metric)
    frames = [d.value for d in app.dataframe]
    situation = next(f for f in frames if "vs_always_long" in f.columns)
    assert len(situation) == 38  # every daily feature
    survival = next(f for f in frames if "long_perp" in f.columns)
    assert survival["leverage"].tolist() == [2, 3, 5, 10, 20]
    assert "No BTC rule has passed its gates" in all_text(app)


def test_btc_tab_of_an_export_before_the_track(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert "This export has no BTC tables yet." in [i.value for i in app.info]


def test_btc_tab_shows_expected_volatility_and_leverage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = make_mart_rows() | make_btc_rows() | make_btc_risk_rows()
    write_mart_export(tmp_path, rows=rows, exported_at=datetime.now(UTC))
    app = run_app(tmp_path, monkeypatch)
    assert not app.exception
    assert "Expected volatility and leverage" in [s.value for s in app.subheader]
    risk = next(df.value for df in app.dataframe if "hold" in df.value.columns)
    assert risk["hold"].tolist() == ["4 h", "12 h", "24 h", "3 d", "7 d", "14 d"]
    assert risk.iloc[0]["long 95 %"] == "9.9x" and risk.iloc[0]["long 99 %"] == "<1x"
    assert risk.iloc[5]["events"] == "FOMC 11-06 19:00, CPI 11-13 13:30"
