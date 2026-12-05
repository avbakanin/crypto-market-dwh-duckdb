"""BTC's volatility forecast and the leverage a position survives (docs/btc_track.md,
"Volatility and leverage").

Run from repo root (reads the warehouse; writes the seeds):
    python -m research.btc_vol

Forecast: the variance of BTC's hourly log returns over the H hours of a trade (entry at the
open of T+1h, as fct_btc_forward_returns), H = 4, 12, 24, 72, 168, 336, from the decision
time T (candles to T-1h). Two models, one fit per horizon:
- HAR (log): log(mean hourly variance over H) = a + b1 log rv_24h + b2 log rv_168h +
  b3 log rv_720h (int_btc__rv_3h), the forecast exp(fit + residual variance / 2);
- EWMA of squared hourly returns (s_t = lambda s_t-1 + (1 - lambda) r2_t from s = 0 at the
  first candle, as int_btc__rv_3h computes it), lambda chosen on the fit period (a grid),
  the forecast h * s at the candle opened T-1h.
Fit 2016-01-01 .. 2021-12-31, tested 2022-01-01 .. 2025-06-30 (windows ending before it);
the holdout's realized variance is not read. QLIKE out of sample decides per horizon, by a
rule fixed before the test: HAR unless EWMA's QLIKE is more than 5 % lower. The chosen
model is refit on 2016-01 .. 2025-06 for the seed (one EWMA lambda at most: SQL computes one
EWMA column). A longer trade's variance is at least a shorter one's (its hours include them):
the forecasts of a decision are made non-decreasing in the horizon (a running maximum), as
mart_btc_risk does, before the MAE quantiles.

Leverage: per side and horizon, the trade's MAE (fct_btc_forward_returns) in units of the
forecast's sigma; its lower quantile at 1 - p gives the MAE that p of trades stay above, and
the leverage whose liquidation distance (1 / L - the 1 % maintenance margin) it does not
reach. Checked out of sample: quantiles of 2016-2021 against the 2022-2025H1 trades.

The seeds (fit on 2016-01 .. 2025-06 once tested): config/btc_vol_model.csv (one row per
horizon) and config/btc_mae_quantiles.csv (side, horizon, p, z); the report
docs/btc_vol_check.csv.
"""

from __future__ import annotations

import argparse
import math
import sys
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import cast

import numpy as np
import pandas as pd
from scipy.signal import lfilter

from research import engine
from research.config import HOLDOUT_START, MAINTENANCE_MARGIN

PROJECT_ROOT = Path(__file__).resolve().parents[1]
HORIZONS = (4, 12, 24, 72, 168, 336)  # hours
FIT_START, TEST_START, END = date(2016, 1, 1), date(2022, 1, 1), HOLDOUT_START
LAMBDAS = (0.90, 0.94, 0.96, 0.97, 0.98, 0.985, 0.99, 0.993, 0.995, 0.997, 0.999)
EWMA_MARGIN = 0.05  # EWMA replaces HAR only if its test QLIKE is lower by more than this
PROBABILITIES = (0.90, 0.95, 0.99)
SIDES = ("long", "short")
LABEL_CADENCE = {4: "3h", 12: "3h", 24: "3h", 72: "1d", 168: "1d", 336: "1d"}
MODEL_SEED = PROJECT_ROOT / "config" / "btc_vol_model.csv"
QUANTILE_SEED = PROJECT_ROOT / "config" / "btc_mae_quantiles.csv"
REPORT = PROJECT_ROOT / "docs" / "btc_vol_check.csv"


def ts(day: date) -> pd.Timestamp:
    return cast(pd.Timestamp, pd.Timestamp(day, tz="UTC"))


def rows_of(df: pd.DataFrame, mask: np.ndarray) -> pd.DataFrame:
    return cast(pd.DataFrame, df.loc[mask])


def items(s: pd.Series, mask: np.ndarray) -> pd.Series:
    return cast(pd.Series, s.loc[mask])


# --- data -----------------------------------------------------------------------------


def hourly_r2(con) -> pd.Series:
    """Squared hourly log returns on a dense hourly grid of candle opens (as
    int_btc__rv_3h: 0 for a missing hour or a return across a gap > 12 hours)."""
    df = con.execute(
        "select open_time, close_price::double as close_price "
        "from staging.int_btc__price_1h order by open_time"
    ).df()
    return r2_grid(df)


def r2_grid(df: pd.DataFrame) -> pd.Series:
    times = pd.to_datetime(df["open_time"], utc=True)
    close = df["close_price"].to_numpy(dtype=float)
    r = np.r_[np.nan, np.diff(np.log(close))]
    seconds = (times - times.iloc[0]).dt.total_seconds().to_numpy()
    step = np.r_[np.nan, np.diff(seconds)]
    r2 = np.where(step <= 12 * 3600, r * r, 0.0)
    series = pd.Series(r2, index=times)
    grid = pd.date_range(times.iloc[0], times.iloc[-1], freq="1h")
    return series.reindex(grid, fill_value=0.0)


def realized(r2: pd.Series, decisions: pd.Series, h: int) -> np.ndarray:
    """Sum of r2 over the candles opened T+1h .. T+h (the trade's hours); NaN past the
    data."""
    cs = np.r_[0.0, np.cumsum(r2.to_numpy())]
    start = r2.index[0]
    first = ((decisions - start) / pd.Timedelta(hours=1)).to_numpy().astype(np.int64) + 1
    last = first + h - 1
    ok = (first >= 0) & (last < len(r2))
    out = np.full(len(decisions), np.nan)
    out[ok] = cs[last[ok] + 1] - cs[first[ok]]
    return out


def ewma(r2: pd.Series, lam: float) -> pd.Series:
    """s_t = lam s_t-1 + (1 - lam) r2_t from s = 0 before the first candle."""
    return pd.Series(lfilter([1 - lam], [1, -lam], r2.to_numpy()), index=r2.index)


def ewma_at(r2: pd.Series, decisions: pd.Series, lam: float) -> np.ndarray:
    """EWMA of r2 at the candle opened T-1h (the last closed at T)."""
    return ewma(r2, lam).reindex(decisions - pd.Timedelta(hours=1)).to_numpy()


def read_inputs(con) -> pd.DataFrame:
    df = con.execute(
        "select decision_time, rv_24h, rv_168h, rv_720h from staging.int_btc__rv_3h "
        "order by decision_time"
    ).df()
    df["decision_time"] = pd.to_datetime(df["decision_time"], utc=True)
    return df


def read_mae(con) -> pd.DataFrame:
    """MAE of every BTC trade exiting before the holdout, per (decision_time, horizon)."""
    parts = " or ".join(
        f"(cadence = '{c}' and horizon_hours = {h})" for h, c in LABEL_CADENCE.items()
    )
    df = con.execute(
        "select decision_time, horizon_hours, mae_long::double as mae_long, "
        "mae_short::double as mae_short from marts.fct_btc_forward_returns "
        f"where ({parts}) and exit_time < ?",
        [ts(END)],
    ).df()
    df["decision_time"] = pd.to_datetime(df["decision_time"], utc=True)
    return df


# --- models ---------------------------------------------------------------------------


def har_design(inputs: pd.DataFrame) -> np.ndarray:
    return np.column_stack(
        [np.ones(len(inputs))]
        + [np.log(inputs[c].to_numpy(dtype=float)) for c in ("rv_24h", "rv_168h", "rv_720h")]
    )


def fit_har(inputs: pd.DataFrame, target: np.ndarray, h: int) -> dict:
    """OLS of log(target / h) on the HAR design; rows with target > 0."""
    ok = target > 0
    x, y = har_design(inputs)[ok], np.log(target[ok] / h)
    beta, *_ = np.linalg.lstsq(x, y, rcond=None)
    resid = y - x @ beta
    return {
        "a": float(beta[0]),
        "b_day": float(beta[1]),
        "b_week": float(beta[2]),
        "b_month": float(beta[3]),
        "resid_var": float(resid.var(ddof=4)),
        "n_fit": int(ok.sum()),
    }


def har_forecast(inputs: pd.DataFrame, p: dict, h: int) -> np.ndarray:
    """Forecast variance of the h hours (a sum, not a mean)."""
    beta = np.array([p["a"], p["b_day"], p["b_week"], p["b_month"]])
    return h * np.exp(har_design(inputs) @ beta + p["resid_var"] / 2)


def qlike(realized_var: np.ndarray, forecast: np.ndarray) -> float:
    ok = (realized_var > 0) & (forecast > 0)
    ratio = realized_var[ok] / forecast[ok]
    return float(np.mean(ratio - np.log(ratio) - 1))


def scores(realized_var: np.ndarray, forecast: np.ndarray) -> dict:
    ok = (realized_var > 0) & (forecast > 0)
    lr, lf = np.log(realized_var[ok]), np.log(forecast[ok])
    return {
        "qlike": qlike(realized_var, forecast),
        "log_bias": float(np.mean(lr - lf)),  # > 0: the forecast is too low
        "log_r2": float(np.corrcoef(lr, lf)[0, 1] ** 2),
        "n": int(ok.sum()),
    }


def period(decisions: pd.Series, h: int, start: date, end: date) -> np.ndarray:
    """Decisions in [start, end) whose trade's last candle opens before end."""
    last = decisions + pd.Timedelta(hours=h)
    return ((decisions >= ts(start)) & (decisions < ts(end)) & (last < ts(end))).to_numpy()


def fit_ewma(r2: pd.Series, decisions: pd.Series, target: np.ndarray, h: int) -> float:
    return min(LAMBDAS, key=lambda lam: qlike(target, h * ewma_at(r2, decisions, lam)))


# --- leverage -------------------------------------------------------------------------


def leverage(mae: float | np.ndarray) -> float | np.ndarray:
    """The largest leverage whose liquidation distance (1 / L - maintenance margin) an
    adverse move of |mae| does not reach."""
    return 1 / (np.abs(mae) + MAINTENANCE_MARGIN)


def mae_z(mae: pd.DataFrame, forecasts: pd.DataFrame) -> pd.DataFrame:
    """MAE in units of the forecast sigma, per trade: columns z_long, z_short."""
    m = mae.merge(forecasts, on=["decision_time", "horizon_hours"], how="inner")
    sigma = np.sqrt(m["forecast"].to_numpy())
    return m.assign(z_long=m["mae_long"] / sigma, z_short=m["mae_short"] / sigma)


def quantiles(z: pd.DataFrame) -> pd.DataFrame:
    rows = [
        {
            "side": side,
            "horizon_hours": int(cast(int, h)),
            "p": p,
            "z": float(np.nanquantile(g[f"z_{side}"], 1 - p)),
            "n": int(np.count_nonzero(~np.isnan(g[f"z_{side}"].to_numpy(dtype=float)))),
        }
        for h, g in z.groupby("horizon_hours")
        for side in SIDES
        for p in PROBABILITIES
    ]
    return pd.DataFrame(rows)


def coverage(z_test: pd.DataFrame, q: pd.DataFrame) -> pd.DataFrame:
    """Share of test trades whose MAE stayed above the fit period's quantile (target p)."""
    out = q.copy()
    shares = []
    for row in q.to_dict("records"):
        mask = (z_test["horizon_hours"] == row["horizon_hours"]).to_numpy()
        g = z_test.loc[mask, f"z_{row['side']}"].dropna().to_numpy()
        shares.append(float((g >= row["z"]).mean()) if len(g) else math.nan)
    return out.assign(test_share_above=shares)


# --- the run --------------------------------------------------------------------------


def evaluate(con) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """(model seed, quantile seed, forecast check, leverage check)."""
    r2 = hourly_r2(con)
    inputs = read_inputs(con)
    decisions = cast(pd.Series, inputs["decision_time"])
    mae = read_mae(con)
    model_rows, check_rows = [], []
    fit_fc: list[np.ndarray] = []
    all_fc: list[np.ndarray] = []
    windows: list[tuple[np.ndarray, np.ndarray]] = []
    for h in HORIZONS:
        target = realized(r2, decisions, h)
        fit = period(decisions, h, FIT_START, TEST_START)
        test = period(decisions, h, TEST_START, END)
        both = period(decisions, h, FIT_START, END)
        har_fit = fit_har(rows_of(inputs, fit), target[fit], h)
        lam = fit_ewma(r2, items(decisions, fit), target[fit], h)
        har_test = scores(target[test], har_forecast(rows_of(inputs, test), har_fit, h))
        ewma_test = scores(target[test], h * ewma_at(r2, items(decisions, test), lam))
        use_ewma = bool(ewma_test["qlike"] < (1 - EWMA_MARGIN) * har_test["qlike"])
        check_rows.append(
            {
                "horizon_hours": h,
                **{f"har_{k}": v for k, v in har_test.items()},
                **{f"ewma_{k}": v for k, v in ewma_test.items() if k != "n"},
                "ewma_lambda": lam,
                "chosen": "ewma" if use_ewma else "har",
            }
        )
        final = fit_har(rows_of(inputs, both), target[both], h)
        lam_final = fit_ewma(r2, items(decisions, both), target[both], h) if use_ewma else None
        chosen = ewma_test if use_ewma else har_test
        model_rows.append(
            {
                "horizon_hours": h,
                "model": "ewma" if use_ewma else "har_log",
                **final,
                "ewma_lambda": lam_final,
                "fit_from": FIT_START.isoformat(),
                "fit_to": date.fromordinal(END.toordinal() - 1).isoformat(),
                "test_qlike": chosen["qlike"],
                "test_log_bias": chosen["log_bias"],
                "test_log_r2": chosen["log_r2"],
            }
        )

        def forecast(rows: np.ndarray, har: dict, lam_: float | None, h: int = h) -> np.ndarray:
            if lam_ is not None:
                return h * ewma_at(r2, items(decisions, rows), lam_)
            return har_forecast(rows_of(inputs, rows), har, h)

        every = np.ones(len(decisions), dtype=bool)
        fit_fc.append(forecast(every, har_fit, lam if use_ewma else None))
        all_fc.append(forecast(every, final, lam_final))
        windows.append((fit | test, both))
    model = pd.DataFrame(model_rows)
    check = pd.DataFrame(check_rows)
    first_fc, final_fc = monotone(np.column_stack(fit_fc)), monotone(np.column_stack(all_fc))
    test_end = [period(decisions, h, TEST_START, END) for h in HORIZONS]
    check["test_qlike_monotone"] = [
        qlike(realized(r2, items(decisions, t), h), first_fc[t, j])
        for j, (h, t) in enumerate(zip(HORIZONS, test_end, strict=True))
    ]

    def long_frame(fc: np.ndarray, keep: int) -> pd.DataFrame:
        return pd.concat(
            pd.DataFrame(
                {
                    "decision_time": items(decisions, w[keep]),
                    "horizon_hours": h,
                    "forecast": fc[w[keep], j],
                }
            )
            for j, (h, w) in enumerate(zip(HORIZONS, windows, strict=True))
        )

    z_first = mae_z(mae, long_frame(first_fc, 0))
    in_fit = (z_first["decision_time"] < ts(TEST_START)).to_numpy()
    lev_check = coverage(rows_of(z_first, ~in_fit), quantiles(rows_of(z_first, in_fit)))
    q_final = quantiles(mae_z(mae, long_frame(final_fc, 1)))
    return model, q_final, check, lev_check


def monotone(forecasts: np.ndarray) -> np.ndarray:
    """Per row (a decision), the running maximum over the horizons in ascending order."""
    return np.fmax.accumulate(forecasts, axis=1)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="BTC volatility forecast and leverage seeds.")
    parser.add_argument(
        "--warehouse", type=Path, default=PROJECT_ROOT / "warehouse" / "crypto_dwh.duckdb"
    )
    args = parser.parse_args(argv)
    with engine.connect(args.warehouse) as con:
        model, q, check, lev_check = evaluate(con)
    if len(set(model["ewma_lambda"].dropna().tolist())) > 1:
        print("More than one EWMA lambda: mart_btc_risk computes one (not written)")
        print(model.to_string())
        return 1
    model.to_csv(MODEL_SEED, index=False, float_format="%.10g", lineterminator="\n")
    q.to_csv(QUANTILE_SEED, index=False, float_format="%.6g", lineterminator="\n")
    report = check.merge(
        lev_check.pivot_table(
            index="horizon_hours", columns=["side", "p"], values="test_share_above"
        ).set_axis(
            [
                f"above_{s}_p{round(p * 100)}"
                for s, p in lev_check.pivot_table(
                    index="horizon_hours", columns=["side", "p"], values="test_share_above"
                ).columns
            ],
            axis=1,
        ),
        on="horizon_hours",
    )
    report.to_csv(REPORT, index=False, float_format="%.4f", lineterminator="\n")
    pd.set_option("display.width", 250)
    print(report.to_string())
    print(q.pivot_table(index="horizon_hours", columns=["side", "p"], values="z").round(2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
