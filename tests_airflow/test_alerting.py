"""Tests of the alerting package (dags/alerting): artifacts, channels, notifiers.

The shapes of run_results.json and sources.json follow live files of dbt 1.12.7 in the
scheduler container; sending goes to a fake urlopen, never to Telegram.
"""

from __future__ import annotations

import io
import json
import urllib.error
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from alerting import callbacks, channels, dbt_artifacts

START = datetime(2026, 11, 22, 15, 7, tzinfo=UTC)
TOKEN = "123456:secret-token"
ENV = {"TELEGRAM_BOT_TOKEN": TOKEN, "TELEGRAM_CHAT_ID": "42"}


def make_result(status: str, name: str, failures: int | None = 0, relation: Any = None, **extra):
    return {
        "status": status,
        "unique_id": f"test.crypto_market_dwh.{name}.0123456789",
        "failures": failures,
        "relation_name": relation,
        "message": None,
        **extra,
    }


def run_results(*results: dict, which: str = "build", at: datetime = START) -> dict:
    stamp = (at + timedelta(seconds=50)).isoformat().replace("+00:00", "Z")
    return {"metadata": {"generated_at": stamp}, "args": {"which": which}, "results": list(results)}


def write(target: Path, name: str, artifact: dict) -> None:
    target.mkdir(parents=True, exist_ok=True)
    (target / name).write_text(json.dumps(artifact), encoding="utf-8")


FAILED_OHLC = make_result(
    "fail",
    "dbt_utils_expression_is_true_stg_binance__klines_1h_ohlc",
    1,
    "CRYPTO_DWH.DQ.dbt_utils_expression_is_true_stg_ohlc",
)
VOLUME_WARN = make_result("warn", "log_volume_zscore", 25, "CRYPTO_DWH.DQ.dq_volume_anomaly")


# --- dbt_artifacts --------------------------------------------------------------------


def test_only_artifacts_generated_since_the_task_started_are_read(tmp_path: Path) -> None:
    write(tmp_path, "run_results.json", run_results(FAILED_OHLC))
    write(tmp_path, "sources.json", run_results(at=START - timedelta(hours=3)))
    assert set(dbt_artifacts.read_fresh_artifacts(tmp_path, START)) == {"run_results.json"}
    assert dbt_artifacts.read_fresh_artifacts(tmp_path, START + timedelta(minutes=5)) == {}


def test_missing_or_broken_artifacts_are_no_artifacts(tmp_path: Path) -> None:
    assert dbt_artifacts.read_fresh_artifacts(tmp_path, START) == {}
    (tmp_path / "run_results.json").write_text("{not json", encoding="utf-8")
    (tmp_path / "sources.json").write_text('{"results": []}', encoding="utf-8")
    assert dbt_artifacts.read_fresh_artifacts(tmp_path, START) == {}


def test_naive_start_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        dbt_artifacts.read_fresh_artifacts(tmp_path, START.replace(tzinfo=None))


@pytest.mark.parametrize(
    ("unique_id", "name"),
    [
        (
            "test.crypto_market_dwh.not_null_dim_symbol_symbol.9f1e2d3c4b",
            "not_null_dim_symbol_symbol",
        ),
        (
            "test.crypto_market_dwh.assert_pump_window_has_every_offset",
            "assert_pump_window_has_every_offset",
        ),
        ("unit_test.crypto_market_dwh.dim_symbol.symbols_join", "dim_symbol.symbols_join"),
        (
            "source.crypto_market_dwh.binance.binance_spot_klines_1h",
            "binance.binance_spot_klines_1h",
        ),
        (
            "operation.crypto_market_dwh.crypto_market_dwh-on-run-end-0",
            "crypto_market_dwh-on-run-end-0",
        ),
    ],
)
def test_node_names(unique_id: str, name: str) -> None:
    assert dbt_artifacts.node_name(unique_id) == name


def test_summary_puts_problems_first_with_their_rows_then_warnings_then_skipped() -> None:
    hook = {
        "status": "error",
        "unique_id": "operation.crypto_market_dwh.crypto_market_dwh-on-run-end-0",
        "failures": None,
        "relation_name": None,
        "message": "Database Error\n  002003: Object does not exist",
    }
    passed = make_result("pass", "unique_dim_symbol_symbol")
    skipped = {"status": "skipped", "unique_id": "model.crypto_market_dwh.fct_pump_events"}
    lines = dbt_artifacts.summarize(run_results(VOLUME_WARN, passed, FAILED_OHLC, skipped, hook))
    assert lines == [
        "FAIL dbt_utils_expression_is_true_stg_binance__klines_1h_ohlc: 1 rows\n"
        "  select * from CRYPTO_DWH.DQ.dbt_utils_expression_is_true_stg_ohlc",
        "ERROR crypto_market_dwh-on-run-end-0: Database Error",
        "WARN log_volume_zscore: 25 rows\n  select * from CRYPTO_DWH.DQ.dq_volume_anomaly",
        "skipped: 1",
    ]


def test_freshness_results_name_the_newest_data_and_its_age() -> None:
    stale = {
        "status": "error",
        "unique_id": "source.crypto_market_dwh.binance.binance_spot_klines_1h",
        "max_loaded_at": "2026-11-21T09:00:00+00:00",
        "max_loaded_at_time_ago_in_s": 30.5 * 3600,
    }
    broken = {
        "status": "runtime error",
        "unique_id": "source.crypto_market_dwh.binance.binance_futures_funding_rate",
        "max_loaded_at_time_ago_in_s": 0,
        "error": "Database Error\n  permission denied",
    }
    assert dbt_artifacts.summarize({"results": [stale, broken]}) == [
        "ERROR binance.binance_spot_klines_1h: newest 2026-11-21T09:00:00+00:00, 30.5 h old",
        "RUNTIME ERROR binance.binance_futures_funding_rate: Database Error",
    ]


def test_long_summaries_are_cut_with_a_count_of_the_rest() -> None:
    failed = [make_result("fail", f"t{i}", 1) for i in range(dbt_artifacts.MAX_LINES + 3)]
    lines = dbt_artifacts.summarize(run_results(*failed))
    assert len(lines) == dbt_artifacts.MAX_LINES + 1
    assert lines[-1] == "… and 3 more"


def test_warning_changes_report_growth_and_resolution_not_steady_or_shrinking() -> None:
    previous = {"steady": 4, "grows": 24, "shrinks": 10, "gone": 2}
    current = {"steady": 4, "grows": 25, "shrinks": 3, "new": 1}
    assert dbt_artifacts.warning_changes(previous, current) == (["grows", "new"], ["gone"])


# --- channels -------------------------------------------------------------------------


class FakeOpener:
    def __init__(self, reply: Any = None, error: BaseException | None = None) -> None:
        self.reply = {"ok": True} if reply is None else reply
        self.error = error
        self.requests: list[Any] = []

    def __call__(self, request: Any, timeout: float) -> io.BytesIO:
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        return io.BytesIO(json.dumps(self.reply).encode())


def test_telegram_message_is_plain_text_to_the_configured_chat() -> None:
    opener = FakeOpener()
    channels.send_telegram("hello_world", ENV, opener)
    (request,) = opener.requests
    assert request.full_url == f"https://api.telegram.org/bot{TOKEN}/sendMessage"
    body = json.loads(request.data)
    text = "[duckdb] hello_world"  # the original's bot is shared: say which pipeline it is
    assert body == {"chat_id": "42", "text": text, "disable_web_page_preview": True}


def test_api_url_can_point_elsewhere_and_a_long_line_is_cut() -> None:
    opener = FakeOpener()
    channels.send_telegram("x" * 5000, {**ENV, "TELEGRAM_API_URL": "http://fake:8000"}, opener)
    (request,) = opener.requests
    assert request.full_url.startswith("http://fake:8000/bot")
    text = json.loads(request.data)["text"]
    assert len(text) == channels.MAX_TEXT and text.endswith("…")
    assert text.startswith("[duckdb] x")  # cut at the end: the prefix survives


def test_a_long_text_goes_as_several_messages_split_at_line_ends() -> None:
    opener = FakeOpener()
    lines = [f"line {i:03d} " + "y" * 90 for i in range(60)]  # 60 x 99 = 5,940 characters
    channels.send_telegram("\n".join(lines), ENV, opener)
    texts = [json.loads(r.data)["text"] for r in opener.requests]
    assert len(texts) == 2
    assert all(t.startswith("[duckdb] ") and len(t) <= channels.MAX_TEXT for t in texts)
    rejoined = "\n".join(t.removeprefix("[duckdb] ") for t in texts)
    assert rejoined == "\n".join(lines)  # nothing lost, no line broken


def test_split_text_caps_the_parts_and_cuts_the_last() -> None:
    parts = channels.split_text("a\nbb\nccc\ndddd\n", limit=4, max_parts=2)
    assert parts == ["a", "bb\n…"]
    assert channels.split_text("", limit=4) == [""]


@pytest.mark.parametrize("missing", ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID"])
def test_missing_variable_is_named_before_any_request(missing: str) -> None:
    opener = FakeOpener()
    with pytest.raises(channels.AlertDeliveryError, match=missing):
        channels.send_telegram("x", {**ENV, missing: ""}, opener)
    assert opener.requests == []


def test_refusal_names_the_reason_but_never_the_token() -> None:
    body = io.BytesIO(
        json.dumps({"ok": False, "description": "Bad Request: chat not found"}).encode()
    )
    refusal = urllib.error.HTTPError(
        f"https://api.telegram.org/bot{TOKEN}/sendMessage", 400, "Bad Request", {}, body
    )  # type: ignore[arg-type]
    with pytest.raises(channels.AlertDeliveryError) as raised:
        channels.send_telegram("x", ENV, FakeOpener(error=refusal))
    assert "chat not found" in str(raised.value)
    assert TOKEN not in str(raised.value)
    assert raised.value.__cause__ is None and raised.value.__suppress_context__


def test_unreachable_api_is_retried_then_fails_without_the_token() -> None:
    error = urllib.error.URLError(f"cannot reach /bot{TOKEN}/sendMessage")
    pauses: list[float] = []
    opener = FakeOpener(error=error)
    with pytest.raises(channels.AlertDeliveryError, match="unreachable") as raised:
        channels.send_telegram("x", ENV, opener, pauses.append)
    assert TOKEN not in str(raised.value)
    assert pauses == list(channels.SEND_PAUSES_S)
    assert len(opener.requests) == len(channels.SEND_PAUSES_S) + 1


def test_a_timeout_then_an_answer_sends_once_more_only() -> None:
    class Flaky(FakeOpener):
        def __call__(self, request: Any, timeout: float) -> io.BytesIO:
            self.error = TimeoutError("timed out") if not self.requests else None
            return super().__call__(request, timeout)

    pauses: list[float] = []
    opener = Flaky()
    channels.send_telegram("hello", ENV, opener, pauses.append)
    assert len(opener.requests) == 2 and pauses == [channels.SEND_PAUSES_S[0]]


def test_a_refusal_is_not_retried() -> None:
    refusal = urllib.error.HTTPError("u", 400, "Bad Request", {}, io.BytesIO(b"{}"))  # type: ignore[arg-type]
    opener = FakeOpener(error=refusal)
    with pytest.raises(channels.AlertDeliveryError, match="refused"):
        channels.send_telegram("x", ENV, opener, lambda s: pytest.fail("no pause"))
    assert len(opener.requests) == 1


def test_reply_without_ok_is_a_failure() -> None:
    with pytest.raises(channels.AlertDeliveryError, match="did not accept"):
        channels.send_telegram("x", ENV, FakeOpener(reply={"ok": False}))


def test_sent_and_refused_texts_are_kept_in_the_outbox_without_the_token(outbox: Path) -> None:
    long = "\n".join(f"строка {i} " + "y" * 90 for i in range(60))  # two messages, one text
    channels.send_telegram(long, ENV, FakeOpener())
    down = FakeOpener(error=urllib.error.URLError(f"cannot reach /bot{TOKEN}/sendMessage"))
    with pytest.raises(channels.AlertDeliveryError):
        channels.send_telegram("lost", ENV, down, lambda s: None)
    raw = outbox.read_bytes().decode()
    first, second = (json.loads(line) for line in raw.splitlines())
    assert first["text"] == long and first["delivered"] and first["error"] is None
    assert second["text"] == "lost" and not second["delivered"]
    assert "unreachable" in second["error"]
    assert datetime.fromisoformat(first["at"]).tzinfo is not None
    assert TOKEN not in raw and ENV["TELEGRAM_CHAT_ID"] not in (second["error"] or "")


def test_a_broken_outbox_does_not_stop_the_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "file").write_bytes(b"")
    monkeypatch.setattr(channels, "OUTBOX", tmp_path / "file" / "outbox.jsonl")
    opener = FakeOpener()
    channels.send_telegram("hello", ENV, opener)
    assert len(opener.requests) == 1
    assert "not in the outbox" in capsys.readouterr().out


def test_ping_retries_then_gives_up_without_the_url() -> None:
    pauses: list[float] = []
    opener = FakeOpener(error=urllib.error.URLError("down"))
    with pytest.raises(channels.AlertDeliveryError, match="3 times") as raised:
        channels.ping("https://hc-ping.com/secret-uuid", opener, pauses.append)
    assert len(opener.requests) == channels.PING_ATTEMPTS
    assert pauses == [channels.PING_PAUSE_S] * (channels.PING_ATTEMPTS - 1)
    assert "secret-uuid" not in str(raised.value)


def test_ping_succeeds_at_the_first_answer() -> None:
    opener = FakeOpener()
    channels.ping("https://hc-ping.com/uuid", opener, lambda s: None)
    assert opener.requests == ["https://hc-ping.com/uuid"]


# --- callbacks ------------------------------------------------------------------------


def fake_ti(task_id: str = "dbt_build", try_number: int = 1, max_tries: int = 0) -> Any:
    return SimpleNamespace(
        dag_id="crypto_pipeline",
        task_id=task_id,
        run_id="scheduled__2026-11-22T15:07:00+00:00",
        try_number=try_number,
        max_tries=max_tries,
        start_date=START,
        log_url=f"http://localhost:8080/dags/crypto_pipeline/runs/r/tasks/{task_id}",
    )


@pytest.fixture()
def target(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "target"
    monkeypatch.setattr(dbt_artifacts, "DBT_TARGET", path)
    monkeypatch.setattr(callbacks, "LOG_ROOT", tmp_path / "logs")
    monkeypatch.setattr(callbacks, "LOG_WAIT_S", 0)
    return path


def log_line(
    event: str,
    logger: str = "airflow.task.hooks.airflow.providers.standard.hooks.subprocess.SubprocessHook",
) -> str:
    return json.dumps({"event": event, "logger": logger, "level": "info"})


def test_dbt_failure_message_names_the_check_its_rows_and_the_log(
    target: Path, tmp_path: Path
) -> None:
    write(target, "run_results.json", run_results(FAILED_OHLC, VOLUME_WARN))
    # dbt's own output ends with its summary line: the artifacts say more, so no tail.
    path = callbacks.log_path(fake_ti(), tmp_path / "logs")
    path.parent.mkdir(parents=True)
    path.write_text(log_line("Done. PASS=116 WARN=2 ERROR=1") + "\n", encoding="utf-8")
    exception = RuntimeError("Bash command failed. The command returned a non-zero exit code 1.")
    text = callbacks.task_failure_text({"ti": fake_ti(), "exception": exception})
    assert text.splitlines()[:3] == [
        "❌ crypto_pipeline: dbt_build failed",
        "run scheduled__2026-11-22T15:07:00+00:00, try 1/1",
        "Bash command failed. The command returned a non-zero exit code 1.",
    ]
    assert (
        "dbt build:\nFAIL dbt_utils_expression_is_true_stg_binance__klines_1h_ohlc: 1 rows" in text
    )
    assert "select * from CRYPTO_DWH.DQ.dbt_utils_expression_is_true_stg_ohlc" in text
    assert text.endswith("log: http://localhost:8080/dags/crypto_pipeline/runs/r/tasks/dbt_build")
    assert "last output" not in text and "Done. PASS" not in text


def test_non_dbt_failure_shows_the_last_output_of_the_command(target: Path, tmp_path: Path) -> None:
    ti = fake_ti("load_raw", try_number=2, max_tries=1)
    path = callbacks.log_path(ti, tmp_path / "logs")
    path.parent.mkdir(parents=True)
    lines = [
        log_line("Running command: ['/usr/bin/bash', '-c', '...']"),
        log_line("Output:"),
        log_line("klines: 1 pending batch"),
        log_line("ERROR: klines 20261122T150710Z: 17518 rows, manifest 8759"),
        log_line("not output", logger="task"),
        log_line("Command exited with return code 1"),
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    text = callbacks.task_failure_text({"ti": ti, "exception": None})
    assert "try 2/2" in text
    tail = "last output:\nklines: 1 pending batch\nERROR: klines 20261122T150710Z: 17518 rows"
    assert f"{tail}, manifest 8759\n" in text
    assert "not output" not in text and "Running command" not in text


def test_dbt_failure_with_no_node_to_blame_shows_the_last_output(
    target: Path, tmp_path: Path
) -> None:
    # 2026-12-05: a source dbt cannot compute the freshness of is left out of sources.json.
    write(target, "sources.json", run_results(which="freshness"))
    ti = fake_ti("source_freshness")
    path = callbacks.log_path(ti, tmp_path / "logs")
    path.parent.mkdir(parents=True)
    error = "Could not compute freshness for source binance_btc_spot_klines_1h: no loaded_at_field"
    path.write_text(log_line(error) + "\n", encoding="utf-8")
    text = callbacks.task_failure_text({"ti": ti, "exception": None})
    assert "dbt source freshness:\n(no failed node)\n" in text
    assert f"last output:\n{error}" in text


def test_failure_message_without_artifacts_or_log_still_says_what_failed(target: Path) -> None:
    ti = SimpleNamespace(
        dag_id="crypto_pipeline", task_id="extract_klines", run_id="r", try_number=3
    )
    assert (
        callbacks.task_failure_text({"ti": ti})
        == "❌ crypto_pipeline: extract_klines failed\nrun r, try 3"
    )


def test_run_callback_stays_silent_on_task_failures_and_reports_timeouts() -> None:
    dag = SimpleNamespace(dag_id="crypto_pipeline")
    assert callbacks.run_failure_text({"dag": dag, "run_id": "r", "reason": "task_failure"}) is None
    text = callbacks.run_failure_text(
        {"dag": dag, "run_id": "r", "reason": "timed_out", "ti": fake_ti()}
    )
    assert text == "❌ crypto_pipeline: run timed_out\nrun r\nlast task: dbt_build"


class FakeVariable:
    def __init__(self, value: Any = None, key: str = callbacks.WARNING_STATE_VARIABLE) -> None:
        self.value = value
        self.sets = 0
        self.key = key

    def get(self, key: str, default: Any = None, deserialize_json: bool = False) -> Any:
        assert key == self.key and deserialize_json
        return default if self.value is None else self.value

    def set(self, key: str, value: Any, serialize_json: bool = False) -> None:
        assert key == self.key and serialize_json
        self.value, self.sets = value, self.sets + 1


@pytest.fixture()
def sent(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    messages: list[str] = []
    monkeypatch.setattr(callbacks, "send_telegram", messages.append)
    return messages


def digest(
    target: Path, monkeypatch: pytest.MonkeyPatch, variable: FakeVariable, *results: dict
) -> None:
    write(target, "run_results.json", run_results(*results))
    monkeypatch.setattr(callbacks, "Variable", variable)
    callbacks.WarningDigestNotifier().notify({"ti": fake_ti()})


def test_first_digest_lists_the_warnings_and_remembers_them(target, monkeypatch, sent) -> None:
    variable = FakeVariable()
    digest(target, monkeypatch, variable, VOLUME_WARN, FAILED_OHLC)
    assert sent == [
        "⚠️ crypto_pipeline: DQ warnings now (first digest, alerts on growth from here)\n"
        "run scheduled__2026-11-22T15:07:00+00:00, dbt_build\n"
        "WARN log_volume_zscore: 25 rows\n  select * from CRYPTO_DWH.DQ.dq_volume_anomaly"
    ]
    assert variable.value == {"log_volume_zscore": 25}


def test_steady_warnings_send_nothing_and_write_nothing(target, monkeypatch, sent) -> None:
    variable = FakeVariable({"log_volume_zscore": 25})
    digest(target, monkeypatch, variable, VOLUME_WARN)
    assert sent == [] and variable.sets == 0


def test_grown_warning_is_sent_with_the_previous_count(target, monkeypatch, sent) -> None:
    variable = FakeVariable({"log_volume_zscore": 24, "funding_gap": 4})
    digest(target, monkeypatch, variable, VOLUME_WARN)
    assert sent[0].splitlines()[2:] == [
        "WARN log_volume_zscore: 24 -> 25 rows",
        "  select * from CRYPTO_DWH.DQ.dq_volume_anomaly",
        "resolved: funding_gap (was 4)",
    ]
    assert variable.value == {"log_volume_zscore": 25}


def test_shrinking_warning_updates_the_state_quietly(target, monkeypatch, sent) -> None:
    variable = FakeVariable({"log_volume_zscore": 30})
    digest(target, monkeypatch, variable, VOLUME_WARN)
    assert sent == [] and variable.value == {"log_volume_zscore": 25}


def test_state_moves_on_only_after_the_message_is_sent(target, monkeypatch) -> None:
    def refuse(text: str) -> None:
        raise channels.AlertDeliveryError("Telegram is unreachable")

    monkeypatch.setattr(callbacks, "send_telegram", refuse)
    variable = FakeVariable({"log_volume_zscore": 24})
    with pytest.raises(channels.AlertDeliveryError):
        digest(target, monkeypatch, variable, VOLUME_WARN)
    assert variable.value == {"log_volume_zscore": 24}


def model_result(name: str, seconds: float) -> dict:
    return {"status": "success", "unique_id": f"model.crypto_market_dwh.{name}",
            "execution_time": seconds, "failures": None, "message": "OK"}  # fmt: skip


def build_of(seconds: float) -> dict:
    models = [model_result(f"m{i}", float(i)) for i in range(1, 8)]
    test = make_result("pass", "unique_m7", execution_time=999.0)  # not a model
    return run_results(*models, test) | {"elapsed_time": seconds}


def test_a_build_over_15_minutes_is_sent_with_its_slowest_models(target, sent) -> None:
    write(target, "run_results.json", build_of(15 * 60 + 30))
    callbacks.BuildDurationNotifier().notify({"ti": fake_ti()})
    assert sent == [
        "⚠️ crypto_pipeline: dbt build took 15.5 min (warning above 15, the task's limit is 20)\n"
        "run scheduled__2026-11-22T15:07:00+00:00, dbt_build\n"
        "slowest models:\n  m7 7 s\n  m6 6 s\n  m5 5 s\n  m4 4 s\n  m3 3 s"
    ]


def test_a_build_of_15_minutes_or_less_sends_nothing(target, sent) -> None:
    write(target, "run_results.json", build_of(15 * 60))
    callbacks.BuildDurationNotifier().notify({"ti": fake_ti()})
    assert sent == []


def test_no_fresh_run_results_no_duration_check(target, sent) -> None:
    stale = build_of(3600) | {"metadata": {"generated_at": "2026-11-21T00:00:00Z"}}
    write(target, "run_results.json", stale)
    callbacks.BuildDurationNotifier().notify({"ti": fake_ti()})
    assert sent == []


def test_heartbeat_pings_the_configured_url(monkeypatch: pytest.MonkeyPatch) -> None:
    pinged: list[str] = []
    monkeypatch.setattr(callbacks, "ping", pinged.append)
    monkeypatch.setenv("PIPELINE_HEARTBEAT_URL", "https://hc-ping.com/uuid")
    callbacks.HeartbeatNotifier().notify({})
    assert pinged == ["https://hc-ping.com/uuid"]
    monkeypatch.setenv("PIPELINE_HEARTBEAT_URL", "")
    with pytest.raises(channels.AlertDeliveryError, match="PIPELINE_HEARTBEAT_URL"):
        callbacks.HeartbeatNotifier().notify({})


# --- late sources ---------------------------------------------------------------------


def freshness(status: str, table: str, hours: float = 1.0) -> dict:
    return {
        "status": status,
        "unique_id": f"source.crypto_market_dwh.market.{table}",
        "max_loaded_at": "2026-11-21T00:00:00+00:00",
        "max_loaded_at_time_ago_in_s": hours * 3600,
    }


def late(target: Path, monkeypatch: pytest.MonkeyPatch, variable: Any, *results: dict) -> None:
    write(target, "sources.json", run_results(*results, which="source"))
    monkeypatch.setattr(callbacks, "Variable", variable)
    callbacks.LateSourceNotifier().notify({"ti": fake_ti("source_freshness")})


def test_late_sources_are_warned_and_errored_ones() -> None:
    artifact = {
        "results": [freshness("pass", "fred_daily"), freshness("warn", "deribit_dvol_1d", 31)]
    }
    assert dbt_artifacts.late_sources(artifact) == {
        "market.deribit_dvol_1d": "WARN market.deribit_dvol_1d: newest "
        "2026-11-21T00:00:00+00:00, 31.0 h old"
    }


def test_a_source_turning_late_is_sent_once_and_its_return_too(target, monkeypatch, sent) -> None:
    variable = FakeVariable([], callbacks.LATE_SOURCES_VARIABLE)
    late(target, monkeypatch, variable, freshness("warn", "deribit_dvol_1d", 31))
    assert sent[0].splitlines() == [
        "⚠️ crypto_pipeline: source late",
        "run scheduled__2026-11-22T15:07:00+00:00, source_freshness",
        "WARN market.deribit_dvol_1d: newest 2026-11-21T00:00:00+00:00, 31.0 h old",
    ]
    assert variable.value == ["market.deribit_dvol_1d"]
    late(target, monkeypatch, variable, freshness("warn", "deribit_dvol_1d", 34))
    assert len(sent) == 1  # still late: no news
    late(target, monkeypatch, variable, freshness("pass", "deribit_dvol_1d"))
    assert sent[1].splitlines()[0] == "✅ crypto_pipeline: sources on time"
    assert sent[1].splitlines()[-1] == "on time again: market.deribit_dvol_1d"
    assert variable.value == []


def test_no_sources_json_no_late_check(target, monkeypatch, sent) -> None:
    monkeypatch.setattr(callbacks, "Variable", FakeVariable([], callbacks.LATE_SOURCES_VARIABLE))
    callbacks.LateSourceNotifier().notify({"ti": fake_ti("source_freshness")})
    assert sent == []
