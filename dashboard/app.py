"""Streamlit dashboard over the newest mart export: pumps, the +-24 h profile, data quality.

Run from the repo root: python -m streamlit run dashboard/app.py
(MARTS_DIR overrides data/marts; in compose the service mounts it read-only.)
The page only lays out what dashboard.data returns; the logic and its tests live there.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

from dashboard import data
from dashboard.data import PumpFilter, Snapshot

MARTS_DIR = Path(
    os.environ.get("MARTS_DIR", Path(__file__).resolve().parents[1] / "data" / "marts")
)

# Chart colors (reference palette, dataviz skill): the event is the series, the control
# a neutral reference; scopes take the first two categorical slots.
EVENT_COLOR = "#2a78d6"
CONTROL_COLOR = "#898781"
SCOPE_COLORS = {"single_coin": "#2a78d6", "multi_coin": "#eb6834"}
SERIES_COLORS = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6"]
# Vega-Lite draws times in the viewer's zone unless told otherwise; the pipeline, the
# schedule and the data are UTC, so the charts are too.
UTC_SCALE = alt.Scale(type="utc")
STATUS_LABELS = {
    "pass": "✅ pass",
    "warn": "⚠️ warn",
    "fail": "❌ fail",
    "error": "❌ error",
    "skipped": "⏭️ skipped",
}

# What the profile says per metric: the findings (docs/findings.md, analysis/).
NOTES = {
    "return_since_start": (
        "**The move is the pump hour itself**, after a quiet run-up: the price is about "
        "1.6 % higher over the 6 hours before the start than ordinary hours would give. "
        "See *Price after the pump hour* for what follows."
    ),
    "return_since_anchor_close": (
        "**No follow-through.** Measured from the close of the pump hour, the median "
        "barely moves over 24 hours and is up about as often as ordinary hours are. "
        "Buying at the end of the pump hour has no edge even before costs."
    ),
    "volume_ratio": (
        "**The footprint before the pump.** Volume runs above its 7-day baseline for the "
        "three hours before the pump, while ordinary hours sit below it. As a predictor it "
        "is weak: a pump follows 0.13 % of hours, so almost every volume spike is a false "
        "alarm."
    ),
    "taker_buy_share": (
        "Aggressive buying shows in the pump hour only; before it the taker share stays "
        "within the range of ordinary hours."
    ),
    "funding_premium_8h": (
        "**No short squeeze in funding.** The premium is below zero before most pumps, but "
        "just as often in ordinary hours: shorts paying longs is the norm, not a setup."
    ),
    "open_interest_change_since_start": (
        "About 30 days of open-interest history: too few events for a conclusion."
    ),
}
RATIO_NOTE = (
    "**A hypothesis, not a finding.** Before the pumps of November 2026 the top traders' "
    "long/short position ratio was about 8 % higher 24 hours earlier than at the start, "
    "while ordinary hours stayed flat: they leaned short into the rise. The events with "
    "long/short history (since 2026-10-23) are 28 on 6 days, mostly three market "
    "rallies: a few observations, not dozens."
)


MISSING = "–"  # a missing value in a table: Streamlit's default writes "None"


def show_table(data: Any, **kwargs: Any) -> Any:
    """st.dataframe with missing values shown as a dash."""
    return st.dataframe(data, placeholder=MISSING, **kwargs)


def number(label: str, fmt: str | None = None) -> Any:
    return st.column_config.NumberColumn(label, format=fmt)


def moment(label: str) -> Any:
    return st.column_config.DatetimeColumn(label, format="YYYY-MM-DD HH:mm")


def utc_text(moment: datetime | pd.Timestamp | None) -> str:
    return "unknown" if moment is None else moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


@st.cache_resource(max_entries=2, show_spinner=False)
def connection(directory: str) -> duckdb.DuckDBPyConnection:
    """One in-memory copy per export, shared by the sessions; each run takes a cursor."""
    return data.open_snapshot(data.read_snapshot(Path(directory)))


def header(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.title("Crypto market signals")
    st.caption(
        "Binance USD-M perpetuals, the top-100 by turnover: a forward paper test of frozen "
        "models, rule candidates from the hypothesis engine, their monitoring and the data "
        "quality behind them. Pumps and Profile: the first study, 23 liquid coins hour by hour."
    )
    as_of = data.data_as_of(con, snapshot)
    st.markdown(
        f"Data as of **{utc_text(as_of)}** (end of the last hourly candle) · "
        f"exported {utc_text(snapshot.exported_at)} · export `{snapshot.export_id}`"
    )
    now = datetime.now(UTC)
    if data.is_stale(snapshot, now):
        hours = data.snapshot_age(snapshot, now).total_seconds() / 3600
        st.warning(
            f"The export is {hours:.0f} hours old; the pipeline exports every 3 hours. "
            "Check the crypto_pipeline DAG."
        )


# --- pumps -------------------------------------------------------------------------------


def pumps_tab(con: duckdb.DuckDBPyConnection) -> None:
    dates = data.event_date_range(con)
    if dates is None:
        st.info("No pump events in this export.")
        return
    symbols = data.symbol_options(con)
    counts = dict(zip(symbols["symbol"], symbols["events"], strict=True))

    left, middle, right = st.columns([2, 3, 2])
    scope = left.radio(
        "Scope", list(data.SCOPES), format_func=data.SCOPES.__getitem__, key="pumps_scope"
    )
    chosen = middle.multiselect(
        "Symbols (all when empty)",
        symbols["symbol"].tolist(),
        format_func=lambda s: f"{s} ({counts[s]})",
    )
    picked = right.date_input(
        "Event dates (UTC)", value=dates, min_value=dates[0], max_value=dates[1]
    )
    left2, right2 = st.columns([3, 2])
    min_rise = left2.slider("Minimum rise in the hour, %", 5.0, 25.0, 5.0, 0.5)
    exclude = right2.checkbox(
        "Leave out events whose window overlaps the previous one of the coin",
        help="Another event of the same coin less than 48 hours earlier.",
    )
    date_from, date_to = (picked[0], picked[-1]) if isinstance(picked, tuple) and picked else dates

    events = data.pump_events(
        con,
        PumpFilter(
            scope=scope,
            symbols=tuple(chosen),
            date_from=date_from,
            date_to=date_to,
            min_return=min_rise / 100,
            exclude_overlaps=exclude,
        ),
    )
    summary = data.pump_summary(events)
    cells = st.columns(5)
    cells[0].metric("Events", summary["events"])
    cells[1].metric("Days with events", summary["days"])
    cells[2].metric("Coins", summary["symbols"])
    cells[3].metric("Single coin / market", f"{summary['single_coin']} / {summary['multi_coin']}")
    median = summary["median_return_1h"]
    cells[4].metric("Median rise", "–" if median is None else f"{median:.1%}")
    st.caption(
        "Coins that rise in the same hour are one market move: days, not events, are the "
        "independent observations."
    )
    if events.empty:
        st.info("No events match the filters.")
        return

    table = data.events_table(events)
    timeline = (
        alt.Chart(table.assign(hour_utc=table["event_hour"].map(utc_text)))
        .mark_circle(size=80, opacity=0.85, stroke="white", strokeWidth=1)
        .encode(
            x=alt.X(
                "event_hour:T",
                title="UTC",
                scale=UTC_SCALE,
                # One tick a month: the default weekly ticks repeat "Dec 2025" four times.
                axis=alt.Axis(format="%b %Y", tickCount="month", labelOverlap=True),
            ),
            y=alt.Y("return_1h:Q", title="Rise in the hour, %"),
            color=alt.Color(
                "scope_label:N",
                title="Scope",
                scale=alt.Scale(
                    domain=[data.SCOPES[s] for s in SCOPE_COLORS],
                    range=list(SCOPE_COLORS.values()),
                ),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("hour_utc:N", title="Hour"),
                alt.Tooltip("symbol:N", title="Coin"),
                alt.Tooltip("return_1h:Q", title="Rise, %", format=".1f"),
                alt.Tooltip("market_breadth:Q", title="Coins rising that hour"),
            ],
        )
        .properties(height=260)
    )
    st.altair_chart(timeline, width="stretch")

    show_table(
        table,
        hide_index=True,
        width="stretch",
        column_order=[
            "event_hour",
            "symbol",
            "scope_label",
            "market_breadth",
            "return_1h",
            "return_4h",
            "return_before",
            "return_after",
            "volume_ratio_before",
            "volume_ratio_event",
            "volume_ratio_after",
            "open_interest_change_before",
            "open_interest_change_after",
            "funding_rate_8h_before",
            "episode_hours",
            "overlaps_previous_event",
        ],
        column_config={
            "event_hour": moment("Hour (UTC)"),
            "symbol": "Coin",
            "scope_label": "Scope",
            "market_breadth": number("Coins that hour"),
            "return_1h": number("Rise 1 h, %", "%.1f"),
            "return_4h": number("Rise 4 h, %", "%.1f"),
            "return_before": number("Price 24 h before, %", "%.1f"),
            "return_after": number("Price 24 h after, %", "%.1f"),
            "volume_ratio_before": number("Volume before, ×", "%.2f"),
            "volume_ratio_event": number("Volume in the hour, ×", "%.2f"),
            "volume_ratio_after": number("Volume after, ×", "%.2f"),
            "open_interest_change_before": number("OI before, %", "%.1f"),
            "open_interest_change_after": number("OI after, %", "%.1f"),
            "funding_rate_8h_before": number("Funding before, bp/8 h", "%.2f"),
            "episode_hours": number("Hours ≥ 5 %"),
            "overlaps_previous_event": st.column_config.CheckboxColumn("Overlaps"),
        },
    )

    st.caption(
        "–: the window has no data there. Open interest starts on 2026-10-22, and events "
        "at the edges of the history lack a full 24 hours before or after."
    )

    st.subheader("One event, hour by hour")
    labels = {
        event_id: f"{utc_text(hour)} · {symbol} · +{rise:.1f} %"
        for event_id, hour, symbol, rise in zip(
            table["pump_event_id"],
            table["event_hour"],
            table["symbol"],
            table["return_1h"],
            strict=True,
        )
    }
    event_id = st.selectbox("Event", list(labels), format_func=labels.__getitem__)
    if event_id is not None:
        event_chart(data.event_window(con, event_id))


def event_chart(window: pd.DataFrame) -> None:
    """Price and volume of one event: two charts, one axis each."""
    window = window.assign(price=window["return_since_start"] * 100, volume=window["volume_ratio"])
    x = alt.X("offset_hours:Q", title="Hours from the pump hour", scale=alt.Scale(domain=[-24, 24]))
    zero = (
        alt.Chart(pd.DataFrame({"offset_hours": [0]}))
        .mark_rule(color=CONTROL_COLOR, strokeDash=[2, 2])
        .encode(x=x)
    )
    price = (
        alt.Chart(window)
        .mark_line(color=EVENT_COLOR, strokeWidth=2, point=alt.OverlayMarkDef(size=30))
        .encode(
            x=x,
            y=alt.Y("price:Q", title="Price vs start, %"),
            tooltip=[
                alt.Tooltip("offset_hours:Q", title="Hour"),
                alt.Tooltip("price:Q", title="%", format=".2f"),
            ],
        )
    )
    volume = (
        alt.Chart(window)
        .mark_bar(color=EVENT_COLOR, opacity=0.8, cornerRadiusTopLeft=2, cornerRadiusTopRight=2)
        .encode(
            x=x,
            y=alt.Y("volume:Q", title="Volume vs 7-day baseline, ×"),
            tooltip=[
                alt.Tooltip("offset_hours:Q", title="Hour"),
                alt.Tooltip("volume:Q", title="×", format=".2f"),
            ],
        )
    )
    left, right = st.columns(2)
    left.altair_chart((zero + price).properties(height=240), width="stretch")
    right.altair_chart((zero + volume).properties(height=240), width="stretch")


# --- profile -----------------------------------------------------------------------------


def profile_tab(con: duckdb.DuckDBPyConnection) -> None:
    scopes, metrics = data.profile_options(con)
    if not metrics:
        st.info("No profile in this export.")
        return
    left, right = st.columns([2, 3])
    scope = left.radio(
        "Events", scopes, format_func=lambda s: data.SCOPES.get(s, s), key="profile_scope"
    )
    metric = right.selectbox("Metric", metrics, format_func=lambda m: data.metric_info(m).label)
    info = data.metric_info(metric)
    st.caption(info.description)

    profile = data.scaled_profile(data.pump_profile(con, scope, metric), metric)
    if profile.empty:
        st.info("No values for this metric in this scope.")
        return
    at_start = profile.loc[profile["offset_hours"] == 0]
    if not at_start.empty:
        st.markdown(
            f"**{at_start['events'].iloc[0]} pump events** against "
            f"{at_start['control_hours'].iloc[0]} ordinary hours of the same coins at "
            "the pump hour; fewer at the edges of the history."
        )
    profile_chart(profile, info)

    note = RATIO_NOTE if "_ratio_" in metric else NOTES.get(metric)
    if note:
        st.info(note)

    show_table(
        data.profile_highlights(profile),
        hide_index=True,
        width="stretch",
        column_order=[
            "offset_hours",
            "events",
            "event_median",
            "event_p25",
            "event_p75",
            "control_median",
            "median_excess",
        ],
        column_config={
            "offset_hours": number("Hour"),
            "events": number("Events"),
            "event_median": number(f"Event median, {info.unit}", "%.2f"),
            "event_p25": number("25th pct", "%.2f"),
            "event_p75": number("75th pct", "%.2f"),
            "control_median": number(f"Ordinary hours, {info.unit}", "%.2f"),
            "median_excess": number("Median excess", "%.2f"),
        },
    )
    st.caption(
        "Median excess: the median over events of (event value − the median of its own "
        "ordinary hours). Hour 0 is the pump hour; values are at the end of each hour."
    )


def profile_chart(profile: pd.DataFrame, info: data.Metric) -> None:
    series = pd.concat(
        [
            profile.assign(series="Pump events (median)", value=profile["event_median"]),
            profile.assign(series="Ordinary hours (median)", value=profile["control_median"]),
        ]
    )
    x = alt.X("offset_hours:Q", title="Hours from the pump hour", scale=alt.Scale(domain=[-24, 24]))
    band = (
        alt.Chart(profile)
        .mark_area(color=EVENT_COLOR, opacity=0.15)
        .encode(x=x, y=alt.Y("event_p25:Q", title=f"{info.label}, {info.unit}"), y2="event_p75:Q")
    )
    lines = (
        alt.Chart(series)
        .mark_line(strokeWidth=2)
        .encode(
            x=x,
            y="value:Q",
            color=alt.Color(
                "series:N",
                title=None,
                scale=alt.Scale(
                    domain=["Pump events (median)", "Ordinary hours (median)"],
                    range=[EVENT_COLOR, CONTROL_COLOR],
                ),
                legend=alt.Legend(orient="top"),
            ),
            strokeDash=alt.StrokeDash(
                "series:N",
                scale=alt.Scale(
                    domain=["Pump events (median)", "Ordinary hours (median)"],
                    range=[[1, 0], [5, 3]],
                ),
                legend=None,
            ),
        )
    )
    hover = alt.selection_point(
        fields=["offset_hours"], nearest=True, on="pointerover", empty=False
    )
    points = (
        alt.Chart(profile)
        .mark_rule(color=CONTROL_COLOR, opacity=0)
        .encode(
            x=x,
            opacity=alt.condition(hover, alt.value(0.6), alt.value(0)),
            tooltip=[
                alt.Tooltip("offset_hours:Q", title="Hour"),
                alt.Tooltip("events:Q", title="Events"),
                alt.Tooltip("event_median:Q", title="Event median", format=".2f"),
                alt.Tooltip("event_p25:Q", title="25th pct", format=".2f"),
                alt.Tooltip("event_p75:Q", title="75th pct", format=".2f"),
                alt.Tooltip("control_median:Q", title="Ordinary hours", format=".2f"),
            ],
        )
        .add_params(hover)
    )
    zero = (
        alt.Chart(pd.DataFrame({"offset_hours": [0]}))
        .mark_rule(color=CONTROL_COLOR, strokeDash=[2, 2])
        .encode(x=x)
    )
    st.altair_chart((band + lines + zero + points).properties(height=340), width="stretch")
    st.caption("Band: the middle half of the events (25th to 75th percentile).")


# --- data quality ------------------------------------------------------------------------


def dq_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    build = data.latest_build(con)
    if build is None:
        st.info("No dbt build in the DQ log of this export.")
    else:
        st.markdown(f"Newest dbt build: **{utc_text(build['run_started_at'])}**")
        cells = st.columns(4)
        cells[0].metric("Checks", build["checks"])
        cells[1].metric("✅ Passed", build["passed"])
        cells[2].metric("⚠️ Warnings", build["warned"])
        cells[3].metric("❌ Failed", build["failed"])
    st.caption(
        "Stop checks protect the marts: one failing stops the pipeline before the export. "
        "Warn checks describe the source (gaps Binance never filled, outliers) and are kept "
        "as findings in the warehouse's dq schema."
    )

    coverage = data.coverage(con, snapshot)
    st.subheader("Coverage")
    if coverage is None:
        st.info("This export predates the coverage table (dq_data_coverage).")
    else:
        show_table(
            coverage,
            hide_index=True,
            width="stretch",
            column_config={
                "scope": "Scope",
                "dataset": "Dataset",
                "row_count": number("Rows"),
                "symbol_count": number("Symbols"),
                "data_from": moment("From (UTC)"),
                "data_to": moment("To (UTC)"),
                "latest_batch_id": "Newest batch",
                "hours_behind_export": number("Hours before the export", "%.1f"),
            },
        )

    checks = data.check_status(con)
    checks = checks.assign(status=checks["status"].map(lambda s: STATUS_LABELS.get(s, s)))
    # The newest build's problems: a check gone from the project keeps its last result.
    problems = checks[(checks["status"] != STATUS_LABELS["pass"]) & checks["in_latest_build"]]
    st.subheader("Checks that need a look" if not problems.empty else "All checks pass")
    check_columns = {
        "check_label": "Check",
        "status": "Status",
        "failures": number("Rows found"),
        "severity": "Severity",
        "model_name": "Model",
        "failures_relation": "Findings table",
        "check_type": "Type",
        "logged_at": moment("Logged (UTC)"),
        "in_latest_build": st.column_config.CheckboxColumn("In newest build"),
    }
    if not problems.empty:
        show_table(problems, hide_index=True, width="stretch", column_config=check_columns)
    with st.expander(f"All {len(checks)} checks, latest result of each"):
        show_table(checks, hide_index=True, width="stretch", column_config=check_columns)

    st.subheader("Warn findings over time")
    history = data.warn_history(con)
    if history.empty:
        st.info("No warn check has found anything so far.")
        return
    labels = sorted(history["check_label"].unique())
    chart = (
        alt.Chart(history.assign(build_utc=history["run_started_at"].map(utc_text)))
        .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=40))
        .encode(
            x=alt.X(
                "run_started_at:T",
                title="dbt build, UTC",
                scale=UTC_SCALE,
                axis=alt.Axis(format="%d %b %H:%M"),
            ),
            y=alt.Y("failures:Q", title="Rows found"),
            color=alt.Color(
                "check_label:N",
                title=None,
                scale=alt.Scale(domain=labels, range=SERIES_COLORS[: len(labels)]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("build_utc:N", title="Build"),
                alt.Tooltip("check_label:N", title="Check"),
                alt.Tooltip("failures:Q", title="Rows found"),
            ],
        )
        .properties(height=260)
    )
    st.altair_chart(chart, width="stretch")


# --- forward test ------------------------------------------------------------------------


def signals_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        "Forward test of the signal versions registered on 2026-11-28 (docs/forward_test.md): "
        "decided at 00:07 UTC from the closed day, entered at 01:00 UTC, logged before the "
        "entry in a chained, append-only log. A paper test until a version runs 183 days with "
        "100 closed trades and a 95 % interval above 0: not a confirmed signal."
    )
    performance = data.signal_performance(con, snapshot)
    log = data.signal_log(con, snapshot)
    if performance is None or log is None:
        st.info("This export has no forward-test tables yet.")
        return
    st.subheader("Results per version")
    show_table(
        performance,
        hide_index=True,
        column_config={
            c: st.column_config.NumberColumn(format="percent")
            for c in (
                "hit_rate",
                "mean_net",
                "ci_low",
                "ci_high",
                "mean_excess",
                "survive_3x_share",
                "worst_net",
            )
        },  # fmt: skip
    )
    st.subheader("Decisions")
    if log.empty:
        st.info("Nothing logged yet: the first decision day is 2026-11-29.")
        return
    show_table(
        log,
        hide_index=True,
        column_config={
            c: st.column_config.NumberColumn(format="percent")
            for c in ("stop_loss", "net_return", "mae", "excess_return")
        },
    )


# --- hypothesis engine -------------------------------------------------------------------


def candidates_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        "Hypothesis engine (docs/hypothesis_engine.md): simple rules through gates 1-5 on the "
        "history, weekly; survivors are followed as CANDIDATES in a paper record (entries "
        "logged before 01:00 UTC, chained). Gate 6 needs 60 trade days (decision days with "
        "closed entries), 183 days and P(edge > 0) >= 0.95 on the prior and on the forward record "
        "alone; a rule becomes a signal only by "
        "the owner's confirmation."
    )
    funnel = data.hypothesis_funnel(con, snapshot)
    status = data.candidate_status(con, snapshot)
    if funnel is None or status is None:
        st.info("This export has no hypothesis-engine tables yet.")
        return
    st.subheader("Funnel")
    show_table(funnel, hide_index=True)
    st.subheader("Candidates")
    percent = st.column_config.NumberColumn(format="percent")
    show_table(
        status,
        hide_index=True,
        column_config={
            c: percent
            for c in (
                "post_p_edge",
                "forward_p_edge",
                "post_p_hit",
                "post_mean_net",
                "realized_mean_net",
                "realized_hit_rate",
                "history_mean_net",
                "history_hit_rate",
                "history_mean_excess",
            )
        },  # fmt: skip
    )
    calibration = data.candidate_calibration(con, snapshot)
    st.subheader("Calibration of the quoted hit probability")
    if calibration is None or calibration.empty:
        st.info("No closed entry yet: the first outcomes come a horizon after the first entry.")
    else:
        show_table(
            calibration,
            hide_index=True,
            column_config={
                c: percent
                for c in (
                    "p_hit_bin",
                    "predicted_hit_rate",
                    "realized_hit_rate",
                    "ci_low",
                    "ci_high",
                )
            },
        )
    entries = data.candidate_entries(con, snapshot)
    if entries is not None and not entries.empty:
        st.subheader("Entries")
        show_table(
            entries,
            hide_index=True,
            column_config={c: percent for c in ("p_edge", "p_hit", "net_return", "mae", "mfe")},
        )


def monitor_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        "Monitoring of the paper test and the candidates (signals/monitor.py), each morning: "
        "realized net against the prediction (the model's score; the expected net logged "
        "with a candidate's entry), drift of the decision days against the history the "
        "estimate comes from, outcomes late more than 4 days after their exit, missed days. "
        "Alerts go to Telegram when they appear and when they clear."
    )
    subjects = data.monitor_subjects(con, snapshot)
    drift = data.monitor_drift(con, snapshot)
    found = data.monitor_alerts(con, snapshot)
    if subjects is None or drift is None or found is None:
        st.info("This export has no monitor tables yet.")
        return
    if subjects.empty:
        st.info("The monitor has not run yet: it runs with the morning message.")
        return
    st.subheader("Alerts")
    if found.empty:
        st.success("No alert in force.")
    for kind, text in zip(found["alert_kind"], found["alert_text"], strict=True):
        st.warning(f"{kind}: {text}")
    percent = st.column_config.NumberColumn(format="percent")
    st.subheader("Calibration, lag and missed days")
    show_table(
        subjects,
        hide_index=True,
        column_config={
            c: percent
            for c in (
                "predicted_net",
                "realized_net",
                "ci_low",
                "ci_high",
                "predicted_hit_rate",
                "realized_hit_rate",
            )
        },  # fmt: skip
    )
    st.subheader("Drift of the decision days")
    st.caption(
        "Alert: at least 20 decision days, a reference of at least 100 days, and 15 % of the "
        "days outside its p1-p99 (2 % expected). PSI and KS are shown only: few days make "
        "them large without drift."
    )
    show_table(drift, hide_index=True, column_config={"out_share": percent})


GROUP_LABELS = {
    "all": "all events",
    "yields_up": "2y yield up ≥5 bp",
    "yields_down": "2y yield down ≥5 bp",
    "flat": "2y yield flat",
    "hike": "hike",
    "cut": "cut",
    "hold": "hold",
    "quarterly": "quarterly",
    "monthly": "monthly",
}
EVENT_NAMES = {
    "FOMC": "FOMC rate decision",
    "CPI": "US CPI",
    "NFP": "US payrolls (NFP)",
    "OPEX": "Deribit option expiry",
}


def events_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        "US macro events (FOMC, CPI, NFP) and Deribit option expiries since 2020 with what "
        "followed them (docs/events.md). Size of the move against the same hours of 30 "
        "ordinary weekdays before each event; direction with the median's 95 % interval "
        "(from 10 events); survival of a 10x position over 24 hours. Surprise = the 2-year "
        "yield's move over the release day (no consensus forecast is free). Context, not a "
        "signal: few events, and the windows of an 08:30 release open 30 minutes before it."
    )
    if not data.has_events(snapshot):
        st.info("This export has no event tables yet.")
        return
    now = datetime.now(UTC)
    st.subheader("Next 45 days")
    upcoming = data.upcoming_events(con, now)
    upcoming["event_type"] = upcoming["event_type"].map(lambda k: EVENT_NAMES.get(k, k))
    show_table(upcoming, hide_index=True, column_config={"event_time_utc": moment("UTC")})

    left, middle, right = st.columns(3)
    kind = left.selectbox("Event", data.EVENT_TYPES, format_func=lambda k: EVENT_NAMES[k])
    symbol = middle.radio("Contract", data.EVENT_SYMBOLS, horizontal=True)
    grouping = right.selectbox("Split by", data.EVENT_GROUPINGS[kind])

    percent = st.column_config.NumberColumn(format="percent")
    ratio = st.column_config.NumberColumn(format="%.1f×")
    summary = data.event_summary(con, kind, symbol)
    summary = summary.loc[summary["grouping"].isin(["all", grouping])]
    summary["group_value"] = summary["group_value"].map(lambda g: GROUP_LABELS.get(g, g))
    st.subheader("What usually happened")
    shown = [
        "group_value", "n_events", "ratio_abs_ret_4h", "abs_ret_4h", "base_abs_ret_4h",
        "ratio_abs_ret_24h", "up_share_24h", "ret_24h", "ret_24h_low", "ret_24h_high",
        "ret_pre_24h", "survive_long_10x", "base_survive_long_10x", "survive_short_10x",
        "base_survive_short_10x",
    ]  # fmt: skip
    config = {c: percent for c in shown if c not in ("group_value", "n_events")}
    config |= {"ratio_abs_ret_4h": ratio, "ratio_abs_ret_24h": ratio}
    show_table(summary[shown], hide_index=True, column_config=config)

    path = data.event_path(con, kind, symbol, grouping)
    if not path.empty:
        path_chart(path)

    st.subheader("History")
    history = data.event_history(con, kind, symbol, now)
    show_table(
        history,
        hide_index=True,
        column_config={"event_time_utc": moment("UTC")}
        | {c: percent for c in ("ret_pre_24h", "ret_1h", "ret_4h", "ret_24h", "ret_72h",
                                "range_24h")},
    )  # fmt: skip


def path_chart(path: pd.DataFrame) -> None:
    """Median path from the anchor, one line per group."""
    path = path.assign(
        median=path["median_ret"] * 100,
        group=path["group_value"].map(lambda g: GROUP_LABELS.get(g, g)),
    )
    x = alt.X(
        "offset_hours:Q", title="Hours from the event's hour", scale=alt.Scale(domain=[-24, 72])
    )
    rules = (
        alt.Chart(pd.DataFrame({"offset_hours": [0]}))
        .mark_rule(color=CONTROL_COLOR, strokeDash=[2, 2])
        .encode(x=x)
    )
    lines = (
        alt.Chart(path)
        .mark_line(strokeWidth=2)
        .encode(
            x=x,
            y=alt.Y("median:Q", title="Median price vs the event hour's open, %"),
            color=alt.Color("group:N", title=None, legend=alt.Legend(orient="top")),
            tooltip=[
                alt.Tooltip("group:N", title="Group"),
                alt.Tooltip("offset_hours:Q", title="Hour"),
                alt.Tooltip("median:Q", title="%", format=".2f"),
                alt.Tooltip("events:Q", title="Events"),
            ],
        )
    )
    st.altair_chart((rules + lines).properties(height=280), width="stretch")


BTC_CADENCES = {"1d": "Daily (decision 00:07 UTC)", "3h": "Intraday (every 3 hours)"}
BTC_HORIZON_LABELS = {
    "1d": "1 day", "3d": "3 days", "7d": "7 days", "14d": "14 days",
    "4h": "4 hours", "12h": "12 hours", "24h": "24 hours",
}  # fmt: skip


def btc_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        "BTCUSDT perpetual alone, ten years of hourly history (Bitstamp 2015, Binance spot "
        "2017, the perpetual from 2020, spliced: docs/btc_track.md). Outcomes are net of "
        "14 bps and of funding (from 2020), entry at the open of the hour after the decision. "
        "Context, not a signal: the quintiles are of the whole history, neighbouring "
        "outcomes overlap, and with ~40 features some quintile always looks good by chance."
    )
    if not data.has_btc(snapshot):
        st.info("This export has no BTC tables yet.")
        return
    day = data.btc_latest(con, "1d")
    hour = data.btc_latest(con, "3h")
    if day is None or hour is None:
        st.info("No BTC decision yet.")
        return
    cols = st.columns(8)
    cols[0].metric(
        "BTC",
        f"{hour['close_price']:,.0f}",
        help=f"Close of {utc_text(hour['decision_time'] - pd.Timedelta(hours=1))}",
    )
    for col, label, value in (
        (cols[1], "24 h", hour["ret_24h"]),
        (cols[2], "7 d", day["ret_7d"]),
        (cols[3], "30 d", day["ret_30d"]),
        (cols[4], "from 365 d high", day["drawdown_365d"]),
        (cols[5], "funding 7 d", day["funding_7d"]),
    ):
        col.metric(label, MISSING if value is None else f"{value:+.2%}")
    rv = day["rv_30d"]
    cols[6].metric("vol 30 d, a year", MISSING if rv is None else f"{rv * 365**0.5:.0%}")
    cols[7].metric("DVOL", MISSING if day["dvol_btc"] is None else f"{day['dvol_btc']:.0f}")

    if data.has_btc_risk(snapshot):
        btc_risk_table(data.btc_risk(con))

    btc_price_chart(data.btc_price_history(con))

    left, right = st.columns(2)
    cadence = left.radio(
        "Decision", list(BTC_CADENCES), format_func=lambda c: BTC_CADENCES[c], horizontal=True
    )
    horizon = right.selectbox(
        "Hold", data.BTC_HORIZONS[cadence], index=len(data.BTC_HORIZONS[cadence]) - 1,
        format_func=lambda h: BTC_HORIZON_LABELS[h],
    )  # fmt: skip
    base = data.btc_baseline(con, cadence, horizon)
    st.subheader("History in this situation")
    st.markdown(
        f"Every decision since 2015 ({base['n']:,.0f}): always long **{base['mean_long']:+.2%}** "
        f"(wins {base['hit_long']:.0%}), always short **{base['mean_short']:+.2%}**; "
        f"the worst 10 % of longs went {base['mae_long_p10']:.1%} against, of shorts "
        f"{base['mae_short_p10']:.1%}. Below, per feature, the decisions in the quintile it "
        "is in now."
    )
    situation = data.btc_situation(con, cadence, horizon)
    if not situation.empty:
        situation["vs_always_long"] = situation["mean_long"] - situation["feature_mean_long"]
        situation = situation.sort_values("vs_always_long", key=lambda c: c.abs(), ascending=False)
        percent = st.column_config.NumberColumn(format="percent")
        lev = st.column_config.NumberColumn(format="%.1f×")
        shown = [
            "label", "now", "percentile", "quintile", "n", "mean_long", "vs_always_long",
            "hit_long", "mean_short", "lev_long_p10", "lev_short_p10",
        ]  # fmt: skip
        show_table(
            situation[shown],
            hide_index=True,
            column_config={
                "label": "feature",
                "now": number("now", "%.4g"),
                "percentile": percent, "mean_long": percent, "vs_always_long": percent,
                "hit_long": percent, "mean_short": percent,
                "lev_long_p10": lev, "lev_short_p10": lev,
            },
        )  # fmt: skip
        st.caption(
            "lev_*_p10: the highest isolated leverage that 90 % of those positions survived "
            "(1 % maintenance). vs_always_long: mean long minus the always-long mean over the "
            "decisions that have the feature (the perpetual's features start in 2020)."
        )

    st.subheader("Leverage that survived")
    survival = data.btc_survival(con, cadence, horizon)
    show_table(
        survival,
        hide_index=True,
        column_config={"leverage": number("leverage", "%d×")}
        | {c: st.column_config.NumberColumn(format="percent") for c in survival.columns[1:]},
    )

    st.subheader("Seasonality")
    view = st.selectbox("Group by", list(data.BTC_SEASONS))
    season = data.btc_seasonality(con, view)
    btc_season_chart(season)

    st.subheader("Rules")
    st.info(
        "No BTC rule is registered yet: the pre-registered grammar btc_v1 and its gates are "
        "stage B4 (docs/btc_track.md)."
    )


def btc_risk_table(risk: pd.DataFrame) -> None:
    """Expected volatility and the leverage that survives, per hold (mart_btc_risk)."""
    if risk.empty:
        return
    st.subheader("Expected volatility and leverage")
    st.caption(
        f"Decision {utc_text(risk['decision_time'].iloc[0])}. Sigma: the forecast standard "
        "deviation of the hold's return (HAR / EWMA on hourly realized variance, fit "
        "2016-2025H1); with events: FOMC and CPI inside the hold add their measured extra "
        "variance. Leverage: the highest isolated leverage (1 % maintenance) whose "
        "liquidation the adverse move of 90 / 95 / 99 % of positions did not reach; out of "
        "sample (2022-2025H1) 89-94 / 93-97 / 98.5-100 % survived. Context, not a signal."
    )
    lev = data.leverage_text
    table = pd.DataFrame(
        {
            "hold": [data.BTC_RISK_HORIZONS[int(h)] for h in risk["horizon_hours"]],
            "sigma": risk["sigma"].map(lambda v: f"±{v:.1%}"),
            "with events": risk["sigma_event"].map(lambda v: f"±{v:.1%}"),
            "events": risk["events_in_window"].fillna(""),
            **{
                f"{side} {p} %": risk[f"lev_{side}_p{p}"].map(lev)
                for side in ("long", "short")
                for p in (90, 95, 99)
            },
        }
    )
    show_table(table, hide_index=True, width="stretch")


def btc_price_chart(history: pd.DataFrame) -> None:
    """Daily close on a log scale with the SMA 200."""
    long = history.melt(
        id_vars=["trade_date"], value_vars=["close_price", "sma200"], var_name="series"
    ).dropna()
    long["series"] = long["series"].replace({"close_price": "close", "sma200": "SMA 200"})
    chart = (
        alt.Chart(long)
        .mark_line(strokeWidth=1.5)
        .encode(
            x=alt.X("trade_date:T", title=None),
            y=alt.Y("value:Q", title="USD (log)", scale=alt.Scale(type="log")),
            color=alt.Color(
                "series:N",
                title=None,
                scale=alt.Scale(range=[EVENT_COLOR, CONTROL_COLOR]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=["trade_date:T", "series:N", alt.Tooltip("value:Q", format=",.0f")],
        )
        .properties(height=280)
    )
    st.altair_chart(chart, use_container_width=True)


def btc_season_chart(season: pd.DataFrame) -> None:
    """Mean net long outcome per group with +-2 standard errors."""
    season = season.assign(
        mean=season["mean_long"] * 100,
        low=(season["mean_long"] - 2 * season["std_error"]) * 100,
        high=(season["mean_long"] + 2 * season["std_error"]) * 100,
        grp=season["grp"].astype(str),
    )
    x = alt.X("grp:N", title=None, sort=None)
    bars = (
        alt.Chart(season)
        .mark_bar(color=EVENT_COLOR)
        .encode(
            x=x,
            y=alt.Y("mean:Q", title="Mean net long, %"),
            tooltip=[
                "grp:N",
                "n:Q",
                alt.Tooltip("mean:Q", format=".3f"),
                alt.Tooltip("hit_long:Q", format=".1%"),
            ],
        )
    )
    errors = alt.Chart(season).mark_rule(color=CONTROL_COLOR).encode(x=x, y="low:Q", y2="high:Q")
    st.altair_chart((bars + errors).properties(height=240), use_container_width=True)


def main() -> None:
    st.set_page_config(page_title="Crypto market signals", page_icon="📈", layout="wide")
    try:
        snapshot = data.latest_snapshot(MARTS_DIR)
    except data.SnapshotError as exc:
        st.error(f"Cannot read the newest export: {exc}")
        st.stop()
    if snapshot is None:
        st.info(
            f"No complete export in {MARTS_DIR} yet: the pipeline writes one after each "
            "successful run (task export_marts)."
        )
        st.stop()
    try:
        con = connection(str(snapshot.directory)).cursor()
    except data.SnapshotError as exc:
        st.error(f"Cannot load the newest export: {exc}")
        st.stop()
    try:
        header(con, snapshot)
        pumps, profile, quality, signals, engine, watch, calendar, btc = st.tabs(
            [
                "Pumps",
                "Profile ±24 h",
                "Data quality",
                "Signals (paper test)",
                "Candidates",
                "Monitor",
                "Events",
                "BTC",
            ]
        )
        with pumps:
            pumps_tab(con)
        with profile:
            profile_tab(con)
        with quality:
            dq_tab(con, snapshot)
        with signals:
            signals_tab(con, snapshot)
        with engine:
            candidates_tab(con, snapshot)
        with watch:
            monitor_tab(con, snapshot)
        with calendar:
            events_tab(con, snapshot)
        with btc:
            btc_tab(con, snapshot)
    finally:
        con.close()


main()
