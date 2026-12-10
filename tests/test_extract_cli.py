"""Tests for the extracts' command line: the exit code tells a batch from 'nothing new'."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from ingestion import (
    extract_funding,
    extract_klines,
    extract_long_short,
    extract_open_interest,
)
from ingestion.extract_cli import extract_each, parse_extract_args

SKIP = 99  # what the Airflow DAG asks for; BashOperator reports it as skipped

# Each extract: its module, the name of its symbol list loader and of its client class.
EXTRACTS = [
    pytest.param(extract_klines, "load_symbols", "BinanceClient", id="klines"),
    pytest.param(extract_funding, "load_contracts", "BinanceFuturesClient", id="funding"),
    pytest.param(extract_open_interest, "load_contracts", "BinanceFuturesClient", id="oi"),
    pytest.param(extract_long_short, "load_contracts", "BinanceFuturesClient", id="long_short"),
]


class OfflineClient:
    """Stands in for a Binance client: main only opens and closes it."""

    def __enter__(self) -> OfflineClient:
        return self

    def __exit__(self, *exc: object) -> None:
        return None


def offline_main(
    monkeypatch: pytest.MonkeyPatch,
    module: ModuleType,
    loader: str,
    client: str,
    batch_dir: Path | None,
) -> Callable[[list[str]], int]:
    """main of an extract whose extract_batch returns batch_dir; no network, no landing zone."""
    monkeypatch.setattr(module, loader, lambda: ["BTCUSDT"])
    monkeypatch.setattr(module, client, OfflineClient)

    def fake_extract_batch(*args: Any, **kwargs: Any) -> Path | None:
        return batch_dir

    monkeypatch.setattr(module, "extract_batch", fake_extract_batch)
    return module.main


@pytest.mark.parametrize(("module", "loader", "client"), EXTRACTS)
def test_nothing_new_is_a_success_by_default(
    monkeypatch: pytest.MonkeyPatch, module: ModuleType, loader: str, client: str
) -> None:
    main = offline_main(monkeypatch, module, loader, client, batch_dir=None)
    assert main([]) == 0


@pytest.mark.parametrize(("module", "loader", "client"), EXTRACTS)
def test_nothing_new_ends_with_the_code_asked_for(
    monkeypatch: pytest.MonkeyPatch, module: ModuleType, loader: str, client: str
) -> None:
    main = offline_main(monkeypatch, module, loader, client, batch_dir=None)
    assert main(["--nothing-new-exit-code", str(SKIP)]) == SKIP


@pytest.mark.parametrize(("module", "loader", "client"), EXTRACTS)
def test_a_written_batch_is_a_success_whatever_the_code_asked_for(
    monkeypatch: pytest.MonkeyPatch, module: ModuleType, loader: str, client: str, tmp_path: Path
) -> None:
    main = offline_main(monkeypatch, module, loader, client, batch_dir=tmp_path)
    assert main(["--nothing-new-exit-code", str(SKIP)]) == 0


@pytest.mark.parametrize(("module", "loader", "client"), EXTRACTS)
def test_bad_exit_code_is_rejected_before_any_work(
    monkeypatch: pytest.MonkeyPatch, module: ModuleType, loader: str, client: str
) -> None:
    def loader_must_not_run() -> list[str]:
        raise AssertionError("symbols loaded before the arguments were checked")

    main = offline_main(monkeypatch, module, loader, client, batch_dir=None)
    monkeypatch.setattr(module, loader, loader_must_not_run)
    with pytest.raises(SystemExit) as raised:
        main(["--nothing-new-exit-code", "256"])
    assert raised.value.code == 2  # argparse's usage error


@pytest.mark.parametrize("code", [0, 255])
def test_exit_code_range_edges_are_accepted(code: int) -> None:
    args = parse_extract_args("x", ["--nothing-new-exit-code", str(code)])
    assert args.nothing_new_exit_code == code


@pytest.mark.parametrize("code", [-1, 256])
def test_exit_code_outside_a_byte_is_rejected(code: int) -> None:
    with pytest.raises(SystemExit):
        parse_extract_args("x", ["--nothing-new-exit-code", str(code)])


def test_extract_each_goes_on_past_a_failed_source(capsys: pytest.CaptureFixture[str]) -> None:
    """A free source that is down is reported and skipped: the others still write their
    batches, so load_raw and the rest of the run are not held back."""

    def down() -> Path | None:
        raise ConnectionError("DefiLlama is down")

    written = extract_each(
        [("A", lambda: Path("a")), ("B", down), ("C", lambda: None), ("D", lambda: Path("d"))]
    )
    assert written == [Path("a"), Path("d")]
    out = capsys.readouterr().out
    assert "WARNING: B failed" in out and "DefiLlama is down" in out


def test_market_and_events_extracts_isolate_their_sources(monkeypatch: pytest.MonkeyPatch) -> None:
    from ingestion import extract_events as ee
    from ingestion import extract_market as em

    def down(*args: object, **kwargs: object) -> Path | None:
        raise RuntimeError("source down")

    monkeypatch.setattr(em, "extract_dvol", down)
    monkeypatch.setattr(em, "extract_stablecoins", lambda client, now_ms: Path("stable"))
    monkeypatch.setattr(em, "extract_fred", down)
    monkeypatch.setattr(em, "extract_coinmetrics", lambda client, now_ms: Path("cm"))
    assert em.extract_all(None, 0) == [Path("stable"), Path("cm")]  # type: ignore[arg-type]

    monkeypatch.setattr(ee, "extract_vintages", down)
    monkeypatch.setattr(ee, "extract_release_dates", lambda api, now_ms: Path("dates"))
    assert ee.extract_all(None, 0) == [Path("dates")]  # type: ignore[arg-type]
