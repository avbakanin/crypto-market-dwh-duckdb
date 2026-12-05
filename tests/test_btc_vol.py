"""BTC volatility forecast and leverage (research/btc_vol.py)."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from research import btc_vol as bv

T0 = pd.Timestamp("2020-01-01 00:00", tz="UTC")


def grid(values: list[float]) -> pd.Series:
    return pd.Series(values, index=pd.date_range(T0, periods=len(values), freq="1h"))


def test_r2_grid_fills_missing_hours_and_drops_returns_across_long_gaps() -> None:
    times = [
        T0,
        T0 + pd.Timedelta(hours=1),
        T0 + pd.Timedelta(hours=3),
        T0 + pd.Timedelta(hours=16),
    ]
    df = pd.DataFrame({"open_time": times, "close_price": [100.0, 110.0, 121.0, 242.0]})
    r2 = bv.r2_grid(df)
    assert len(r2) == 17 and r2.iloc[0] == 0.0  # the first candle has no return
    assert r2.iloc[1] == pytest.approx(np.log(1.1) ** 2)
    assert r2.iloc[2] == 0.0  # a missing hour
    assert r2.iloc[3] == pytest.approx(np.log(1.1) ** 2)  # across a 2-hour gap: kept
    assert r2.iloc[16] == 0.0  # across a 13-hour gap: left out


def test_realized_sums_the_trades_hours_from_t_plus_one() -> None:
    r2 = grid([float(k) for k in range(10)])  # r2 of the candle opened at hour k is k
    decisions = pd.Series([T0 + pd.Timedelta(hours=3), T0 + pd.Timedelta(hours=7)])
    # T = 03:00: candles opened 04:00 .. 05:00 for h = 2 (entry at T+1h).
    assert bv.realized(r2, decisions, 2).tolist()[0] == 4 + 5
    assert np.isnan(bv.realized(r2, decisions, 3)[1])  # 08..10: past the data


def test_ewma_starts_at_zero_and_reads_the_candle_before_t() -> None:
    r2 = grid([0.0, 1.0, 1.0, 1.0])
    s = bv.ewma(r2, 0.5)
    assert s.tolist() == [0.0, 0.5, 0.75, 0.875]
    assert bv.ewma_at(r2, pd.Series([T0 + pd.Timedelta(hours=3)]), 0.5).tolist() == [0.75]


def test_har_fit_recovers_its_coefficients_and_forecasts_a_sum() -> None:
    rng = np.random.default_rng(0)
    inputs = pd.DataFrame(
        np.exp(rng.normal(-8, 1, (500, 3))), columns=["rv_24h", "rv_168h", "rv_720h"]
    )
    x = bv.har_design(inputs)
    true = np.array([-1.0, 0.4, 0.3, 0.2])
    target = 12 * np.exp(x @ true)  # no noise
    p = bv.fit_har(inputs, target, 12)
    assert [p["a"], p["b_day"], p["b_week"], p["b_month"]] == pytest.approx(true.tolist())
    assert p["resid_var"] == pytest.approx(0.0, abs=1e-20)
    assert bv.har_forecast(inputs, p, 12) == pytest.approx(target)


def test_qlike_is_zero_for_a_perfect_forecast_and_punishes_a_low_one_more() -> None:
    rv = np.array([1.0, 2.0, 4.0])
    assert bv.qlike(rv, rv) == pytest.approx(0.0)
    assert bv.qlike(rv, rv / 2) > bv.qlike(rv, rv * 2)


def test_period_needs_the_trades_last_hour_before_the_end() -> None:
    decisions = pd.Series(pd.to_datetime(["2021-12-31 18:00", "2021-12-31 21:00"], utc=True))
    inside = bv.period(decisions, 3, date(2021, 1, 1), date(2022, 1, 1))
    assert inside.tolist() == [True, False]  # 21:00 + 3 h reaches 2022-01-01 00:00


def test_monotone_makes_longer_horizons_at_least_shorter_ones() -> None:
    fc = np.array([[1.0, 3.0, 2.0], [1.0, np.nan, 0.5]])
    assert bv.monotone(fc).tolist() == [[1.0, 3.0, 3.0], [1.0, 1.0, 1.0]]


def test_leverage_leaves_the_maintenance_margin() -> None:
    assert bv.leverage(-0.09) == pytest.approx(10.0)  # 9 % + 1 %
    assert np.asarray(bv.leverage(np.array([0.0]))).tolist() == pytest.approx([100.0])


def test_quantiles_and_coverage_of_mae_in_sigmas() -> None:
    rng = np.random.default_rng(1)
    n = 20_000
    times = pd.date_range(T0, periods=n, freq="3h")
    sigma = np.exp(rng.normal(-3, 0.5, n))
    mae = pd.DataFrame(
        {
            "decision_time": times,
            "horizon_hours": 24,
            "mae_long": -np.abs(rng.normal(0, 1, n)) * sigma,
            "mae_short": -np.abs(rng.normal(0, 2, n)) * sigma,
        }
    )
    forecasts = pd.DataFrame({"decision_time": times, "horizon_hours": 24, "forecast": sigma**2})
    z = bv.mae_z(mae, forecasts)
    q = bv.quantiles(z.iloc[: n // 2])
    row = q[(q["side"] == "long") & (q["p"] == 0.9)].iloc[0]
    assert row["z"] == pytest.approx(-1.645, abs=0.05)  # |N(0, 1)| exceeds 1.645 10 % of the time
    short = q[(q["side"] == "short") & (q["p"] == 0.9)].iloc[0]
    assert short["z"] == pytest.approx(2 * row["z"], rel=0.05)
    cov = bv.coverage(z.iloc[n // 2 :], q)
    assert cov["test_share_above"].to_numpy() == pytest.approx(cov["p"].to_numpy(), abs=0.01)
