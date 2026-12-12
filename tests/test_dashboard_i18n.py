"""The Russian dashboard: every text of the page has its translation, the placeholders of a
template match, and the whole page renders in Russian with nothing left untranslated."""

from __future__ import annotations

import ast
import json
import string
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from dashboard import data, i18n
from tests.factories import make_btc_risk_rows, make_btc_rows, make_mart_rows, write_mart_export

APP = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
# Module-level dicts of app.py whose values the page shows through t().
APP_LABEL_DICTS = {
    "STATUS_LABELS", "NOTES", "GROUP_LABELS", "GROUPING_LABELS", "EVENT_NAMES", "BTC_CADENCES",
    "BTC_HORIZON_LABELS", "EVENT_SUMMARY_LABELS", "EVENT_HISTORY_LABELS",
}  # fmt: skip


def app_texts() -> set[str]:
    """The literals app.py passes to t(), and the values of its label dicts."""
    texts: set[str] = set()
    tree = ast.parse(APP.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "t"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            texts.add(node.args[0].value)
    for node in tree.body:
        if not isinstance(node, ast.Assign) or not isinstance(node.targets[0], ast.Name):
            continue
        name = node.targets[0].id
        if name in APP_LABEL_DICTS and isinstance(node.value, ast.Dict):
            texts |= {
                v.value
                for v in node.value.values
                if isinstance(v, ast.Constant) and isinstance(v.value, str)
            }
        if name == "RATIO_NOTE" and isinstance(node.value, ast.Constant):
            texts.add(str(node.value.value))
    return texts


def data_texts() -> set[str]:
    """The labels dashboard/data.py hands to the page."""
    texts = set(data.SCOPES.values()) | set(data.BTC_SEASONS)
    texts |= set(data.BTC_DAILY_FEATURES.values()) | set(data.BTC_3H_FEATURES.values())
    texts |= set(data.BTC_RISK_HORIZONS.values())
    for metric in data.METRICS.values():
        texts |= {metric.label, metric.unit, metric.description}
    return texts | {data.metric_info("not_a_metric").description}


def test_the_text_scan_finds_the_page() -> None:
    """Guards the scan itself: an empty set would pass the next test vacuously."""
    texts = app_texts()
    assert len(texts) > 150
    assert "Crypto market signals" in texts and "✅ pass" in texts and "hike" in texts


def test_every_text_of_the_page_has_a_russian_translation() -> None:
    missing = sorted((app_texts() | data_texts()) - set(i18n.RU))
    assert not missing, missing


def fields(template: str) -> set[str]:
    return {name for _, name, _, _ in string.Formatter().parse(template) if name}


@pytest.mark.parametrize("english", [k for k in i18n.RU if "{" in k or "{" in i18n.RU[k]])
def test_a_template_keeps_its_placeholders(english: str) -> None:
    assert fields(i18n.RU[english]) == fields(english)


def full_export(directory: Path) -> None:
    """Rows for every tab, so the Russian page renders each table and chart."""
    now = datetime.now(UTC)
    rows = make_mart_rows() | make_btc_rows() | make_btc_risk_rows()
    rows["fct_signal_log"] = [
        {"decision_date": date(2026, 11, 29), "version": "fwd_v", "status": "trade",
         "symbol": "C1USDT", "side": "long", "outcome_status": "open"},
    ]  # fmt: skip
    rows["mart_signal_performance"] = [
        {"version": "fwd_v", "days_logged": 1, "trades": 1, "criteria_met": False}
    ]
    rows["mart_hypothesis_funnel"] = [
        {"step": 1, "stage": "grammar", "kind": "-", "rules": 15872, "engine_run_id": "r"}
    ]
    rows["mart_candidate_status"] = [
        {"rule_hash": "h1", "rule_text": "fa > q90 -> long 7d", "state": "candidate"}
    ]
    rows["fct_candidate_entries"] = [
        {"decision_date": date(2026, 11, 30), "rule_hash": "h1", "symbol": "C1USDT",
         "rule_text": "fa > q90 -> long 7d", "side": "long", "horizon_days": 7, "p_hit": 0.58,
         "is_closed": True, "net_return": 0.01},
    ]  # fmt: skip
    rows["mart_candidate_calibration"] = [
        {"p_hit_bin": 0.55, "closed_entries": 1, "predicted_hit_rate": 0.58, "is_off": False}
    ]
    rows["mart_monitor_subjects"] = [
        {"as_of": date(2026, 12, 20), "stream": "forward", "subject": "fwd_v",
         "subject_text": "fwd_v", "closed_entries": 31, "alerts": ""},
    ]  # fmt: skip
    rows["mart_monitor_drift"] = [
        {"stream": "candidate", "subject": "h1", "subject_text": "fa > q90 -> long 7d",
         "feature": "fa", "reference": "history", "out_share": 0.0, "is_alert": False},
    ]  # fmt: skip
    rows["mart_monitor_alerts"] = []
    rows["fct_market_events"] = [
        {"event_id": "FOMC-past", "event_type": "FOMC", "event_time_utc": now - timedelta(30),
         "outcome_text": "cut 25bp to 3.75%", "yield_group": "yields_down",
         "decision_group": "cut"},
        {"event_id": "OPEX-next", "event_type": "OPEX", "event_time_utc": now + timedelta(3),
         "detail": "quarterly"},
    ]  # fmt: skip
    rows["fct_market_event_windows"] = [
        {"event_id": "FOMC-past", "symbol": "BTCUSDT", "window_kind": "event", "ret_24h": -0.02}
    ]
    rows["fct_market_event_path"] = [
        {"event_id": "FOMC-past", "symbol": "BTCUSDT", "offset_hours": h, "ret_from_anchor": r}
        for h, r in ((-1, 0.01), (0, 0.0), (1, -0.01))
    ]
    rows["mart_market_event_summary"] = [
        {"event_type": "FOMC", "grouping": "all", "group_value": "all", "symbol": "BTCUSDT",
         "n_events": 56},
    ]  # fmt: skip
    write_mart_export(directory, rows=rows, exported_at=now)


def test_the_whole_page_renders_in_russian(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    full_export(tmp_path)
    monkeypatch.setenv("MARTS_DIR", str(tmp_path))
    i18n.MISSED.clear()
    app = AppTest.from_file(str(APP), default_timeout=60)
    app.session_state[i18n.KEY] = "ru"
    app.run()
    assert not app.exception, [e.message for e in app.exception]
    count = len(next(s for s in app.selectbox if s.label == "Метрика").options)
    for index in range(count):
        next(s for s in app.selectbox if s.label == "Метрика").select_index(index).run()
    assert not app.exception, [e.message for e in app.exception]
    assert not i18n.MISSED, sorted(i18n.MISSED)
    assert [t.label for t in app.tabs][:3] == ["Пампы", "Профиль ±24 ч", "Качество данных"]
    assert app.title[0].value == "Сигналы крипторынка"
    funnel = next(d.value for d in app.dataframe if "stage" in d.value.columns)
    assert funnel["stage"].tolist() == ["грамматика"]
    log = next(d.value for d in app.dataframe if "outcome_status" in d.value.columns)
    assert log[["status", "side", "outcome_status"]].values.tolist() == [
        ["сделка", "лонг", "открыта"]
    ]
    upcoming = next(d.value for d in app.dataframe if "event_type" in d.value.columns)
    assert upcoming["detail"].tolist() == ["квартальная"]
    specs = [json.loads(c.proto.spec) for c in app.get("vega_lite_chart")]
    assert len(specs) >= 5  # timeline, event, profile, events path, BTC price and seasons
    assert all(s["config"]["locale"]["time"]["shortMonths"][0] == "янв" for s in specs)


def test_a_code_from_the_data_keeps_what_it_does_not_know() -> None:
    assert i18n.value("no_trade") == "без сделки"
    assert i18n.value("history 2020-01-01..2025-06-30") == "история 2020-01-01..2025-06-30"
    assert i18n.value("history of a coin") == "history of a coin"
    assert i18n.value("brand_new_code") == "brand_new_code"
    assert i18n.value(None) is None


def test_the_switch_goes_back_to_english_and_stays_in_the_url(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_mart_export(tmp_path, exported_at=datetime.now(UTC))
    monkeypatch.setenv("MARTS_DIR", str(tmp_path))
    app = AppTest.from_file(str(APP), default_timeout=60)
    app.query_params[i18n.KEY] = "ru"
    app.run()
    assert app.title[0].value == "Сигналы крипторынка"
    app.radio(key=i18n.KEY).set_value("en").run()
    assert not app.exception
    assert app.title[0].value == "Crypto market signals"
    assert [t.label for t in app.tabs][0] == "Pumps"
    specs = [json.loads(c.proto.spec) for c in app.get("vega_lite_chart")]
    assert specs and all("locale" not in s.get("config", {}) for s in specs)
    assert app.query_params[i18n.KEY] == "en"


def test_every_column_header_has_english_and_russian() -> None:
    assert set(i18n.COLUMNS_EN) == set(i18n.COLUMNS_RU)
    assert all(i18n.column(name, "en") != name or name == "n" for name in i18n.COLUMNS_EN)


def test_the_english_page_labels_the_mart_columns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    full_export(tmp_path)
    monkeypatch.setenv("MARTS_DIR", str(tmp_path))
    app = AppTest.from_file(str(APP), default_timeout=60)
    app.run()
    assert not app.exception, [e.message for e in app.exception]
    funnel = next(d for d in app.dataframe if "stage" in d.value.columns)
    labels = {k: v.get("label") for k, v in json.loads(funnel.proto.columns).items()}
    assert labels["stage"] == "Stage" and labels["rules"] == "Rules"
    assert funnel.value["stage"].tolist() == ["grammar"]  # codes stay as they are in English
