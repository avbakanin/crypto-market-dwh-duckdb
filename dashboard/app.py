"""Streamlit dashboard over the newest mart export: pumps, the +-24 h profile, data quality.

Run from the repo root: python -m streamlit run dashboard/app.py
(MARTS_DIR overrides data/marts; in compose the service mounts it read-only.)
The page only lays out what dashboard.data returns; the logic and its tests live there.
Every text goes through i18n.t: English is the key, the Russian is in dashboard/i18n.py.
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

from dashboard import data, i18n
from dashboard.data import PumpFilter, Snapshot
from dashboard.i18n import t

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


def show_table(frame: Any, column_config: dict[str, Any] | None = None, **kwargs: Any) -> Any:
    """st.dataframe with missing values shown as a dash. Every shown column without a label
    gets a readable one from i18n in the page's language (labels given here are already
    translated); in Russian, the codes in the cells (trade, long, open ...) too."""
    config = dict(column_config or {})
    lang = i18n.language()
    shown = kwargs.get("column_order") or list(frame.columns)
    for column in shown:
        entry = config.get(column)
        if entry is None:
            config[column] = i18n.column(column, lang)
        elif isinstance(entry, dict) and not entry.get("label"):
            config[column] = {**entry, "label": i18n.column(column, lang)}
    if lang != "en":
        codes = [c for c in shown if c in i18n.CODE_COLUMNS]
        if codes:
            frame = frame.assign(**{c: frame[c].map(i18n.value) for c in codes})
    return st.dataframe(frame, placeholder=MISSING, column_config=config, **kwargs)


def show_chart(chart: Any, target: Any = st) -> None:
    """An Altair chart at full width; in Russian, months and weekdays on the axes and in
    the tooltips are Russian too (Vega's time locale)."""
    if i18n.language() != "en":
        chart = chart.configure(locale=alt.Locale(time=alt.TimeLocale(**i18n.TIME_LOCALE_RU)))
    target.altair_chart(chart, width="stretch")


def number(label: str, fmt: str | None = None) -> Any:
    return st.column_config.NumberColumn(label, format=fmt)


def text_column(label: str) -> Any:
    return st.column_config.TextColumn(label)


def moment(label: str) -> Any:
    return st.column_config.DatetimeColumn(label, format="YYYY-MM-DD HH:mm")


def utc_text(moment: datetime | pd.Timestamp | None) -> str:
    return t("unknown") if moment is None else moment.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


@st.cache_resource(max_entries=2, show_spinner=False)
def connection(directory: str) -> duckdb.DuckDBPyConnection:
    """One in-memory copy per export, shared by the sessions; each run takes a cursor."""
    return data.open_snapshot(data.read_snapshot(Path(directory)))


def title_bar() -> None:
    """The title and the language switch; the choice stays in the URL (?lang=ru)."""
    title, switch = st.columns([9, 1], vertical_alignment="center")
    title.title(t("Crypto market signals"))
    switch.radio(
        "Language",
        list(i18n.LANGUAGES),
        format_func=i18n.LANGUAGES.__getitem__,
        key=i18n.KEY,
        horizontal=True,
        label_visibility="collapsed",
        on_change=i18n.remember,
    )


def header(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        t(
            "Binance USD-M perpetuals, the top-100 by turnover: a forward paper test of frozen "
            "models, rule candidates from the hypothesis engine, their monitoring and the data "
            "quality behind them. Pumps and Profile: the first study, 23 liquid coins hour by "
            "hour."
        )
    )
    as_of = data.data_as_of(con, snapshot)
    st.markdown(
        t(
            "Data as of **{as_of}** (end of the last hourly candle) · exported {exported} · "
            "export `{export_id}`"
        ).format(
            as_of=utc_text(as_of),
            exported=utc_text(snapshot.exported_at),
            export_id=snapshot.export_id,
        )
    )
    now = datetime.now(UTC)
    if data.is_stale(snapshot, now):
        hours = data.snapshot_age(snapshot, now).total_seconds() / 3600
        st.warning(
            t(
                "The export is {hours:.0f} hours old; the pipeline exports every 3 hours. "
                "Check the crypto_pipeline DAG."
            ).format(hours=hours)
        )


def labelled(labels: dict[str, str], key: Any, tr: Any = t) -> Any:
    """The translated label of a known key; anything else as it is."""
    return tr(labels[key]) if key in labels else key


def scope_label(scope: str) -> str:
    return t(data.SCOPES.get(scope, scope))


def scope_option(tr: Any) -> Any:
    return lambda scope: tr(data.SCOPES.get(scope, scope))


# --- pumps -------------------------------------------------------------------------------


def pumps_tab(con: duckdb.DuckDBPyConnection) -> None:
    dates = data.event_date_range(con)
    if dates is None:
        st.info(t("No pump events in this export."))
        return
    symbols = data.symbol_options(con)
    counts = dict(zip(symbols["symbol"], symbols["events"], strict=True))

    tr = i18n.translator()
    left, middle, right = st.columns([2, 3, 2])
    scope = left.radio(
        t("Scope"), list(data.SCOPES), format_func=scope_option(tr), key="pumps_scope"
    )
    chosen = middle.multiselect(
        t("Symbols (all when empty)"),
        symbols["symbol"].tolist(),
        format_func=lambda s: f"{s} ({counts[s]})",
    )
    picked = right.date_input(
        t("Event dates (UTC)"), value=dates, min_value=dates[0], max_value=dates[1]
    )
    left2, right2 = st.columns([3, 2])
    min_rise = left2.slider(t("Minimum rise in the hour, %"), 5.0, 25.0, 5.0, 0.5)
    exclude = right2.checkbox(
        t("Leave out events whose window overlaps the previous one of the coin"),
        help=t("Another event of the same coin less than 48 hours earlier."),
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
    cells[0].metric(t("Events"), summary["events"])
    cells[1].metric(t("Days with events"), summary["days"])
    cells[2].metric(t("Coins"), summary["symbols"])
    cells[3].metric(
        t("Single coin / market"), f"{summary['single_coin']} / {summary['multi_coin']}"
    )
    median = summary["median_return_1h"]
    cells[4].metric(t("Median rise"), "–" if median is None else f"{median:.1%}")
    st.caption(
        t(
            "Coins that rise in the same hour are one market move: days, not events, are the "
            "independent observations."
        )
    )
    if events.empty:
        st.info(t("No events match the filters."))
        return

    table = data.events_table(events)
    table["scope_label"] = table["event_scope"].map(scope_label)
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
            y=alt.Y("return_1h:Q", title=t("Rise in the hour, %")),
            color=alt.Color(
                "scope_label:N",
                title=t("Scope"),
                scale=alt.Scale(
                    domain=[scope_label(s) for s in SCOPE_COLORS],
                    range=list(SCOPE_COLORS.values()),
                ),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("hour_utc:N", title=t("Hour")),
                alt.Tooltip("symbol:N", title=t("Coin")),
                alt.Tooltip("return_1h:Q", title=t("Rise, %"), format=".1f"),
                alt.Tooltip("market_breadth:Q", title=t("Coins rising that hour")),
            ],
        )
        .properties(height=260)
    )
    show_chart(timeline)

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
            "event_hour": moment(t("Hour (UTC)")),
            "symbol": t("Coin"),
            "scope_label": t("Scope"),
            "market_breadth": number(t("Coins that hour")),
            "return_1h": number(t("Rise 1 h, %"), "%.1f"),
            "return_4h": number(t("Rise 4 h, %"), "%.1f"),
            "return_before": number(t("Price 24 h before, %"), "%.1f"),
            "return_after": number(t("Price 24 h after, %"), "%.1f"),
            "volume_ratio_before": number(t("Volume before, ×"), "%.2f"),
            "volume_ratio_event": number(t("Volume in the hour, ×"), "%.2f"),
            "volume_ratio_after": number(t("Volume after, ×"), "%.2f"),
            "open_interest_change_before": number(t("OI before, %"), "%.1f"),
            "open_interest_change_after": number(t("OI after, %"), "%.1f"),
            "funding_rate_8h_before": number(t("Funding before, bp/8 h"), "%.2f"),
            "episode_hours": number(t("Hours ≥ 5 %")),
            "overlaps_previous_event": st.column_config.CheckboxColumn(t("Overlaps")),
        },
    )

    st.caption(
        t(
            "–: the window has no data there. Open interest starts on 2026-10-22, and events "
            "at the edges of the history lack a full 24 hours before or after."
        )
    )

    st.subheader(t("One event, hour by hour"))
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
    event_id = st.selectbox(t("Event"), list(labels), format_func=labels.__getitem__)
    if event_id is not None:
        event_chart(data.event_window(con, event_id))


def event_chart(window: pd.DataFrame) -> None:
    """Price and volume of one event: two charts, one axis each."""
    window = window.assign(price=window["return_since_start"] * 100, volume=window["volume_ratio"])
    x = alt.X(
        "offset_hours:Q", title=t("Hours from the pump hour"), scale=alt.Scale(domain=[-24, 24])
    )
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
            y=alt.Y("price:Q", title=t("Price vs start, %")),
            tooltip=[
                alt.Tooltip("offset_hours:Q", title=t("Hour")),
                alt.Tooltip("price:Q", title="%", format=".2f"),
            ],
        )
    )
    volume = (
        alt.Chart(window)
        .mark_bar(color=EVENT_COLOR, opacity=0.8, cornerRadiusTopLeft=2, cornerRadiusTopRight=2)
        .encode(
            x=x,
            y=alt.Y("volume:Q", title=t("Volume vs 7-day baseline, ×")),
            tooltip=[
                alt.Tooltip("offset_hours:Q", title=t("Hour")),
                alt.Tooltip("volume:Q", title="×", format=".2f"),
            ],
        )
    )
    left, right = st.columns(2)
    show_chart((zero + price).properties(height=240), left)
    show_chart((zero + volume).properties(height=240), right)


# --- profile -----------------------------------------------------------------------------


def profile_tab(con: duckdb.DuckDBPyConnection) -> None:
    scopes, metrics = data.profile_options(con)
    if not metrics:
        st.info(t("No profile in this export."))
        return
    tr = i18n.translator()
    left, right = st.columns([2, 3])
    scope = left.radio(t("Events"), scopes, format_func=scope_option(tr), key="profile_scope")
    metric = right.selectbox(
        t("Metric"), metrics, format_func=lambda m: metric_text(m, tr, "label")
    )
    unit = metric_text(metric, t, "unit")
    st.caption(metric_text(metric, t, "description"))

    profile = data.scaled_profile(data.pump_profile(con, scope, metric), metric)
    if profile.empty:
        st.info(t("No values for this metric in this scope."))
        return
    at_start = profile.loc[profile["offset_hours"] == 0]
    if not at_start.empty:
        st.markdown(
            t(
                "**{events} pump events** against {controls} ordinary hours of the same coins "
                "at the pump hour; fewer at the edges of the history."
            ).format(events=at_start["events"].iloc[0], controls=at_start["control_hours"].iloc[0])
        )
    profile_chart(profile, metric_text(metric, t, "label"), unit)

    note = RATIO_NOTE if "_ratio_" in metric else NOTES.get(metric)
    if note:
        st.info(t(note))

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
            "offset_hours": number(t("Hour")),
            "events": number(t("Events")),
            "event_median": number(t("Event median, {unit}").format(unit=unit), "%.2f"),
            "event_p25": number(t("25th pct"), "%.2f"),
            "event_p75": number(t("75th pct"), "%.2f"),
            "control_median": number(t("Ordinary hours, {unit}").format(unit=unit), "%.2f"),
            "median_excess": number(t("Median excess"), "%.2f"),
        },
    )
    st.caption(
        t(
            "Median excess: the median over events of (event value − the median of its own "
            "ordinary hours). Hour 0 is the pump hour; values are at the end of each hour."
        )
    )


def metric_text(metric: str, tr: Any, part: str) -> str:
    """A known metric's text translated; a metric new to the dashboard as it is."""
    text = getattr(data.metric_info(metric), part)
    return tr(text) if metric in data.METRICS else text


def profile_chart(profile: pd.DataFrame, label: str, unit: str) -> None:
    event_series, control_series = t("Pump events (median)"), t("Ordinary hours (median)")
    series = pd.concat(
        [
            profile.assign(series=event_series, value=profile["event_median"]),
            profile.assign(series=control_series, value=profile["control_median"]),
        ]
    )
    x = alt.X(
        "offset_hours:Q", title=t("Hours from the pump hour"), scale=alt.Scale(domain=[-24, 24])
    )
    band = (
        alt.Chart(profile)
        .mark_area(color=EVENT_COLOR, opacity=0.15)
        .encode(x=x, y=alt.Y("event_p25:Q", title=f"{label}, {unit}"), y2="event_p75:Q")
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
                    domain=[event_series, control_series],
                    range=[EVENT_COLOR, CONTROL_COLOR],
                ),
                legend=alt.Legend(orient="top"),
            ),
            strokeDash=alt.StrokeDash(
                "series:N",
                scale=alt.Scale(domain=[event_series, control_series], range=[[1, 0], [5, 3]]),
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
                alt.Tooltip("offset_hours:Q", title=t("Hour")),
                alt.Tooltip("events:Q", title=t("Events")),
                alt.Tooltip("event_median:Q", title=t("Event median"), format=".2f"),
                alt.Tooltip("event_p25:Q", title=t("25th pct"), format=".2f"),
                alt.Tooltip("event_p75:Q", title=t("75th pct"), format=".2f"),
                alt.Tooltip("control_median:Q", title=t("Ordinary hours"), format=".2f"),
            ],
        )
        .add_params(hover)
    )
    zero = (
        alt.Chart(pd.DataFrame({"offset_hours": [0]}))
        .mark_rule(color=CONTROL_COLOR, strokeDash=[2, 2])
        .encode(x=x)
    )
    show_chart((band + lines + zero + points).properties(height=340))
    st.caption(t("Band: the middle half of the events (25th to 75th percentile)."))


# --- data quality ------------------------------------------------------------------------


def dq_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    build = data.latest_build(con)
    if build is None:
        st.info(t("No dbt build in the DQ log of this export."))
    else:
        st.markdown(
            t("Newest dbt build: **{moment}**").format(moment=utc_text(build["run_started_at"]))
        )
        cells = st.columns(4)
        cells[0].metric(t("Checks"), build["checks"])
        cells[1].metric(t("✅ Passed"), build["passed"])
        cells[2].metric(t("⚠️ Warnings"), build["warned"])
        cells[3].metric(t("❌ Failed"), build["failed"])
    st.caption(
        t(
            "Stop checks protect the marts: one failing stops the pipeline before the export. "
            "Warn checks describe the source (gaps Binance never filled, outliers) and are kept "
            "as findings in the warehouse's dq schema."
        )
    )

    coverage = data.coverage(con, snapshot)
    st.subheader(t("Coverage"))
    if coverage is None:
        st.info(t("This export predates the coverage table (dq_data_coverage)."))
    else:
        show_table(
            coverage,
            hide_index=True,
            width="stretch",
            column_config={
                "scope": t("Scope"),
                "dataset": t("Dataset"),
                "row_count": number(t("Rows")),
                "symbol_count": number(t("Symbols")),
                "data_from": moment(t("From (UTC)")),
                "data_to": moment(t("To (UTC)")),
                "latest_batch_id": t("Newest batch"),
                "hours_behind_export": number(t("Hours before the export"), "%.1f"),
            },
        )

    checks = data.check_status(con)
    passed = t(STATUS_LABELS["pass"])
    checks = checks.assign(status=checks["status"].map(lambda s: labelled(STATUS_LABELS, s)))
    # The newest build's problems: a check gone from the project keeps its last result.
    problems = checks[(checks["status"] != passed) & checks["in_latest_build"]]
    st.subheader(t("Checks that need a look") if not problems.empty else t("All checks pass"))
    check_columns = {
        "check_label": t("Check"),
        "status": t("Status"),
        "failures": number(t("Rows found")),
        "severity": t("Severity"),
        "model_name": t("Model"),
        "failures_relation": t("Findings table"),
        "check_type": t("Type"),
        "logged_at": moment(t("Logged (UTC)")),
        "in_latest_build": st.column_config.CheckboxColumn(t("In newest build")),
    }
    if not problems.empty:
        show_table(problems, hide_index=True, width="stretch", column_config=check_columns)
    with st.expander(t("All {count} checks, latest result of each").format(count=len(checks))):
        show_table(checks, hide_index=True, width="stretch", column_config=check_columns)

    st.subheader(t("Warn findings over time"))
    history = data.warn_history(con)
    if history.empty:
        st.info(t("No warn check has found anything so far."))
        return
    labels = sorted(history["check_label"].unique())
    chart = (
        alt.Chart(history.assign(build_utc=history["run_started_at"].map(utc_text)))
        .mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=40))
        .encode(
            x=alt.X(
                "run_started_at:T",
                title=t("dbt build, UTC"),
                scale=UTC_SCALE,
                axis=alt.Axis(format="%d %b %H:%M"),
            ),
            y=alt.Y("failures:Q", title=t("Rows found")),
            color=alt.Color(
                "check_label:N",
                title=None,
                scale=alt.Scale(domain=labels, range=SERIES_COLORS[: len(labels)]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("build_utc:N", title=t("Build")),
                alt.Tooltip("check_label:N", title=t("Check")),
                alt.Tooltip("failures:Q", title=t("Rows found")),
            ],
        )
        .properties(height=260)
    )
    show_chart(chart)


# --- forward test ------------------------------------------------------------------------


def percent_columns(*columns: str) -> dict[str, Any]:
    return {c: st.column_config.NumberColumn(format="percent") for c in columns}


def signals_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        t(
            "Forward test of the signal versions registered on 2026-11-28 "
            "(docs/forward_test.md): decided at 00:07 UTC from the closed day, entered at "
            "01:00 UTC, logged before the entry in a chained, append-only log. A paper test "
            "until a version runs 183 days with 100 closed trades and a 95 % interval above 0: "
            "not a confirmed signal."
        )
    )
    performance = data.signal_performance(con, snapshot)
    log = data.signal_log(con, snapshot)
    if performance is None or log is None:
        st.info(t("This export has no forward-test tables yet."))
        return
    st.subheader(t("Results per version"))
    show_table(
        performance,
        hide_index=True,
        column_config=percent_columns(
            "hit_rate", "mean_net", "ci_low", "ci_high", "mean_excess", "survive_3x_share",
            "worst_net",
        ),
    )  # fmt: skip
    st.subheader(t("Decisions"))
    if log.empty:
        st.info(t("Nothing logged yet: the first decision day is 2026-11-29."))
        return
    show_table(
        log,
        hide_index=True,
        column_config=percent_columns("stop_loss", "net_return", "mae", "excess_return"),
    )


# --- hypothesis engine -------------------------------------------------------------------


def candidates_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        t(
            "Hypothesis engine (docs/hypothesis_engine.md): simple rules through gates 1-5 on "
            "the history, weekly; survivors are followed as CANDIDATES in a paper record "
            "(entries logged before 01:00 UTC, chained). Gate 6 needs 60 trade days (decision "
            "days with closed entries), 183 days and P(edge > 0) >= 0.95 on the prior and on "
            "the forward record alone; a rule becomes a signal only by the owner's "
            "confirmation."
        )
    )
    funnel = data.hypothesis_funnel(con, snapshot)
    status = data.candidate_status(con, snapshot)
    if funnel is None or status is None:
        st.info(t("This export has no hypothesis-engine tables yet."))
        return
    st.subheader(t("Funnel"))
    show_table(funnel, hide_index=True)
    st.subheader(t("Candidates"))
    show_table(
        status,
        hide_index=True,
        column_config=percent_columns(
            "post_p_edge", "forward_p_edge", "post_p_hit", "post_mean_net", "realized_mean_net",
            "realized_hit_rate", "history_mean_net", "history_hit_rate", "history_mean_excess",
        ),
    )  # fmt: skip
    calibration = data.candidate_calibration(con, snapshot)
    st.subheader(t("Calibration of the quoted hit probability"))
    if calibration is None or calibration.empty:
        st.info(t("No closed entry yet: the first outcomes come a horizon after the first entry."))
    else:
        show_table(
            calibration,
            hide_index=True,
            column_config=percent_columns(
                "p_hit_bin", "predicted_hit_rate", "realized_hit_rate", "ci_low", "ci_high"
            ),
        )
    entries = data.candidate_entries(con, snapshot)
    if entries is not None and not entries.empty:
        st.subheader(t("Entries"))
        show_table(
            entries,
            hide_index=True,
            column_config=percent_columns("p_edge", "p_hit", "net_return", "mae", "mfe"),
        )


def monitor_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        t(
            "Monitoring of the paper test and the candidates (signals/monitor.py), each "
            "morning: realized net against the prediction (the model's score; the expected net "
            "logged with a candidate's entry), drift of the decision days against the history "
            "the estimate comes from, outcomes late more than 4 days after their exit, missed "
            "days. Alerts go to Telegram when they appear and when they clear."
        )
    )
    subjects = data.monitor_subjects(con, snapshot)
    drift = data.monitor_drift(con, snapshot)
    found = data.monitor_alerts(con, snapshot)
    if subjects is None or drift is None or found is None:
        st.info(t("This export has no monitor tables yet."))
        return
    if subjects.empty:
        st.info(t("The monitor has not run yet: it runs with the morning message."))
        return
    st.subheader(t("Alerts"))
    if found.empty:
        st.success(t("No alert in force."))
    # The alert texts come from signals/monitor.py, in English, as Telegram gets them.
    for kind, text in zip(found["alert_kind"], found["alert_text"], strict=True):
        st.warning(f"{kind}: {text}")
    st.subheader(t("Calibration, lag and missed days"))
    show_table(
        subjects,
        hide_index=True,
        column_config=percent_columns(
            "predicted_net", "realized_net", "ci_low", "ci_high", "predicted_hit_rate",
            "realized_hit_rate",
        ),
    )  # fmt: skip
    st.subheader(t("Drift of the decision days"))
    st.caption(
        t(
            "Alert: at least 20 decision days, a reference of at least 100 days, and 15 % of "
            "the days outside its p1-p99 (2 % expected). PSI and KS are shown only: few days "
            "make them large without drift."
        )
    )
    show_table(drift, hide_index=True, column_config=percent_columns("out_share"))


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
GROUPING_LABELS = {
    "all": "all events",
    "yields": "2y yield move",
    "decision": "rate decision",
    "detail": "quarterly / monthly",
}
EVENT_NAMES = {
    "FOMC": "FOMC rate decision",
    "CPI": "US CPI",
    "NFP": "US payrolls (NFP)",
    "OPEX": "Deribit option expiry",
}


def group_label(group: Any) -> Any:
    return labelled(GROUP_LABELS, group)


# Medians over the events (the 95 % interval of the 24-hour median from 10 events); "normal"
# is the same hours of the 30 ordinary weekdays before each event.
EVENT_SUMMARY_LABELS = {
    "ratio_abs_ret_4h": "Move 4 h vs normal",
    "abs_ret_4h": "|Move| 4 h",
    "base_abs_ret_4h": "|Move| 4 h, normal",
    "ratio_abs_ret_24h": "Move 24 h vs normal",
    "up_share_24h": "Up after 24 h",
    "ret_24h": "Return 24 h",
    "ret_24h_low": "Return 24 h, 95 % low",
    "ret_24h_high": "Return 24 h, 95 % high",
    "ret_pre_24h": "Return 24 h before",
    "survive_long_10x": "Long 10x survived",
    "base_survive_long_10x": "Long 10x survived, normal",
    "survive_short_10x": "Short 10x survived",
    "base_survive_short_10x": "Short 10x survived, normal",
}
EVENT_HISTORY_LABELS = {
    "ret_pre_24h": "24 h before",
    "ret_1h": "1 h",
    "ret_4h": "4 h",
    "ret_24h": "24 h",
    "ret_72h": "72 h",
    "range_24h": "Range 24 h",
}


def events_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        t(
            "US macro events (FOMC, CPI, NFP) and Deribit option expiries since 2020 with what "
            "followed them (docs/events.md). Size of the move against the same hours of 30 "
            "ordinary weekdays before each event; direction with the median's 95 % interval "
            "(from 10 events); survival of a 10x position over 24 hours. Surprise = the 2-year "
            "yield's move over the release day (no consensus forecast is free). Context, not a "
            "signal: few events, and the windows of an 08:30 release open 30 minutes before it."
        )
    )
    if not data.has_events(snapshot):
        st.info(t("This export has no event tables yet."))
        return
    now = datetime.now(UTC)
    st.subheader(t("Next 45 days"))
    upcoming = data.upcoming_events(con, now)
    upcoming["event_type"] = upcoming["event_type"].map(lambda k: labelled(EVENT_NAMES, k))
    upcoming["detail"] = upcoming["detail"].map(group_label)
    show_table(
        upcoming,
        hide_index=True,
        column_config={
            "event_time_utc": moment("UTC"),
            "event_type": text_column(t("Event")),
            "detail": text_column(t("Detail")),
        },
    )

    tr = i18n.translator()
    left, middle, right = st.columns(3)
    kind = left.selectbox(t("Event"), data.EVENT_TYPES, format_func=lambda k: tr(EVENT_NAMES[k]))
    symbol = middle.radio(t("Contract"), data.EVENT_SYMBOLS, horizontal=True)
    grouping = right.selectbox(
        t("Split by"),
        data.EVENT_GROUPINGS[kind],
        format_func=lambda g: labelled(GROUPING_LABELS, g, tr),
    )

    summary = data.event_summary(con, kind, symbol)
    summary = summary.loc[summary["grouping"].isin(["all", grouping])]
    summary["group_value"] = summary["group_value"].map(group_label)
    st.subheader(t("What usually happened"))
    config = {"group_value": text_column(t("Group")), "n_events": number(t("Events"))}
    config |= {
        c: number(t(label), "%.1f×" if c.startswith("ratio_") else "percent")
        for c, label in EVENT_SUMMARY_LABELS.items()
    }
    show_table(summary[list(config)], hide_index=True, column_config=config)

    path = data.event_path(con, kind, symbol, grouping)
    if not path.empty:
        path_chart(path)

    st.subheader(t("History"))
    history = data.event_history(con, kind, symbol, now)
    history["detail"] = history["detail"].map(group_label)
    show_table(
        history,
        hide_index=True,
        column_config={
            "event_time_utc": moment("UTC"),
            "detail": text_column(t("Detail")),
            "outcome_text": text_column(t("Outcome")),
            "dgs2_change_bp": number(t("2y yield, bp"), "%+d"),
        }
        | {c: number(t(label), "percent") for c, label in EVENT_HISTORY_LABELS.items()},
    )


def path_chart(path: pd.DataFrame) -> None:
    """Median path from the anchor, one line per group."""
    path = path.assign(median=path["median_ret"] * 100, group=path["group_value"].map(group_label))
    x = alt.X(
        "offset_hours:Q",
        title=t("Hours from the event's hour"),
        scale=alt.Scale(domain=[-24, 72]),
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
            y=alt.Y("median:Q", title=t("Median price vs the event hour's open, %")),
            color=alt.Color("group:N", title=None, legend=alt.Legend(orient="top")),
            tooltip=[
                alt.Tooltip("group:N", title=t("Group")),
                alt.Tooltip("offset_hours:Q", title=t("Hour")),
                alt.Tooltip("median:Q", title="%", format=".2f"),
                alt.Tooltip("events:Q", title=t("Events")),
            ],
        )
    )
    show_chart((rules + lines).properties(height=280))


BTC_CADENCES = {"1d": "Daily (decision 00:07 UTC)", "3h": "Intraday (every 3 hours)"}
BTC_HORIZON_LABELS = {
    "1d": "1 day", "3d": "3 days", "7d": "7 days", "14d": "14 days",
    "4h": "4 hours", "12h": "12 hours", "24h": "24 hours",
}  # fmt: skip


def btc_tab(con: duckdb.DuckDBPyConnection, snapshot: Snapshot) -> None:
    st.caption(
        t(
            "BTCUSDT perpetual alone, ten years of hourly history (Bitstamp 2015, Binance spot "
            "2017, the perpetual from 2020, spliced: docs/btc_track.md). Outcomes are net of "
            "14 bps and of funding (from 2020), entry at the open of the hour after the "
            "decision. Context, not a signal: the quintiles are of the whole history, "
            "neighbouring outcomes overlap, and with ~40 features some quintile always looks "
            "good by chance."
        )
    )
    if not data.has_btc(snapshot):
        st.info(t("This export has no BTC tables yet."))
        return
    day = data.btc_latest(con, "1d")
    hour = data.btc_latest(con, "3h")
    if day is None or hour is None:
        st.info(t("No BTC decision yet."))
        return
    cols = st.columns(8)
    cols[0].metric(
        "BTC",
        f"{hour['close_price']:,.0f}",
        help=t("Close of {moment}").format(
            moment=utc_text(hour["decision_time"] - pd.Timedelta(hours=1))
        ),
    )
    for col, label, value in (
        (cols[1], "24 h", hour["ret_24h"]),
        (cols[2], "7 d", day["ret_7d"]),
        (cols[3], "30 d", day["ret_30d"]),
        (cols[4], "from 365 d high", day["drawdown_365d"]),
        (cols[5], "funding 7 d", day["funding_7d"]),
    ):
        col.metric(t(label), MISSING if value is None else f"{value:+.2%}")
    rv = day["rv_30d"]
    cols[6].metric(t("vol 30 d, a year"), MISSING if rv is None else f"{rv * 365**0.5:.0%}")
    cols[7].metric("DVOL", MISSING if day["dvol_btc"] is None else f"{day['dvol_btc']:.0f}")

    if data.has_btc_risk(snapshot):
        btc_risk_table(data.btc_risk(con))

    btc_price_chart(data.btc_price_history(con))

    tr = i18n.translator()
    left, right = st.columns(2)
    cadence = left.radio(
        t("Decision"), list(BTC_CADENCES), format_func=lambda c: tr(BTC_CADENCES[c]),
        horizontal=True,
    )  # fmt: skip
    horizon = right.selectbox(
        t("Hold"), data.BTC_HORIZONS[cadence], index=len(data.BTC_HORIZONS[cadence]) - 1,
        format_func=lambda h: tr(BTC_HORIZON_LABELS[h]),
    )  # fmt: skip
    base = data.btc_baseline(con, cadence, horizon)
    st.subheader(t("History in this situation"))
    st.markdown(
        t(
            "Every decision since 2015 ({n:,.0f}): always long **{mean_long:+.2%}** (wins "
            "{hit_long:.0%}), always short **{mean_short:+.2%}**; the worst 10 % of longs went "
            "{mae_long_p10:.1%} against, of shorts {mae_short_p10:.1%}. Below, per feature, "
            "the decisions in the quintile it is in now."
        ).format(
            n=base["n"],
            mean_long=base["mean_long"],
            hit_long=base["hit_long"],
            mean_short=base["mean_short"],
            mae_long_p10=base["mae_long_p10"],
            mae_short_p10=base["mae_short_p10"],
        )
    )
    situation = data.btc_situation(con, cadence, horizon)
    if not situation.empty:
        situation["vs_always_long"] = situation["mean_long"] - situation["feature_mean_long"]
        situation = situation.sort_values("vs_always_long", key=lambda c: c.abs(), ascending=False)
        situation["label"] = situation["label"].map(t)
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
                "label": t("feature"),
                "now": number(t("now"), "%.4g"),
                "percentile": percent, "mean_long": percent, "vs_always_long": percent,
                "hit_long": percent, "mean_short": percent,
                "lev_long_p10": lev, "lev_short_p10": lev,
            },
        )  # fmt: skip
        st.caption(
            t(
                "lev_*_p10: the highest isolated leverage that 90 % of those positions survived "
                "(1 % maintenance). vs_always_long: mean long minus the always-long mean over "
                "the decisions that have the feature (the perpetual's features start in 2020)."
            )
        )

    st.subheader(t("Leverage that survived"))
    survival = data.btc_survival(con, cadence, horizon)
    show_table(
        survival,
        hide_index=True,
        column_config={"leverage": number(t("leverage"), "%d×")}
        | percent_columns(*survival.columns[1:]),
    )

    st.subheader(t("Seasonality"))
    view = st.selectbox(t("Group by"), list(data.BTC_SEASONS), format_func=tr)
    season = data.btc_seasonality(con, view)
    btc_season_chart(season)

    st.subheader(t("Rules"))
    st.info(
        t(
            "No BTC rule has passed its gates: btc_v1 has no survivor, btc_v2 was not "
            "registered for lack of power; btc_v3 (BTCUSDT liquidations) is judged on forward "
            "data only and shows in the BTC Telegram message (docs/btc_track.md)."
        )
    )


def btc_risk_table(risk: pd.DataFrame) -> None:
    """Expected volatility and the leverage that survives, per hold (mart_btc_risk)."""
    if risk.empty:
        return
    st.subheader(t("Expected volatility and leverage"))
    st.caption(
        t(
            "Decision {moment}. Sigma: the forecast standard deviation of the hold's return "
            "(HAR / EWMA on hourly realized variance, fit 2016-2025H1); with events: FOMC and "
            "CPI inside the hold add their measured extra variance. Leverage: the highest "
            "isolated leverage (1 % maintenance) whose liquidation the adverse move of "
            "90 / 95 / 99 % of positions did not reach; out of sample (2022-2025H1) "
            "89-94 / 93-97 / 98.5-100 % survived. Context, not a signal."
        ).format(moment=utc_text(risk["decision_time"].iloc[0]))
    )
    lev = data.leverage_text
    table = pd.DataFrame(
        {
            "hold": [t(data.BTC_RISK_HORIZONS[int(h)]) for h in risk["horizon_hours"]],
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
    long["series"] = long["series"].replace({"close_price": t("close"), "sma200": "SMA 200"})
    chart = (
        alt.Chart(long)
        .mark_line(strokeWidth=1.5)
        .encode(
            x=alt.X("trade_date:T", title=None),
            y=alt.Y("value:Q", title=t("USD (log)"), scale=alt.Scale(type="log")),
            color=alt.Color(
                "series:N",
                title=None,
                scale=alt.Scale(range=[EVENT_COLOR, CONTROL_COLOR]),
                legend=alt.Legend(orient="top"),
            ),
            tooltip=[
                alt.Tooltip("trade_date:T", title=t("Date")),
                alt.Tooltip("series:N", title=t("Series")),
                alt.Tooltip("value:Q", title="USD", format=",.0f"),
            ],
        )
        .properties(height=280)
    )
    show_chart(chart)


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
            y=alt.Y("mean:Q", title=t("Mean net long, %")),
            tooltip=[
                alt.Tooltip("grp:N", title=t("Group")),
                alt.Tooltip("n:Q", title=t("Decisions")),
                alt.Tooltip("mean:Q", title=t("Mean net long, %"), format=".3f"),
                alt.Tooltip("hit_long:Q", title=t("Wins"), format=".1%"),
            ],
        )
    )
    errors = alt.Chart(season).mark_rule(color=CONTROL_COLOR).encode(x=x, y="low:Q", y2="high:Q")
    show_chart((bars + errors).properties(height=240))


def main() -> None:
    i18n.init()
    st.set_page_config(page_title=t("Crypto market signals"), page_icon="📈", layout="wide")
    title_bar()
    try:
        snapshot = data.latest_snapshot(MARTS_DIR)
    except data.SnapshotError as exc:
        st.error(t("Cannot read the newest export: {error}").format(error=exc))
        st.stop()
    if snapshot is None:
        st.info(
            t(
                "No complete export in {directory} yet: the pipeline writes one after each "
                "successful run (task export_marts)."
            ).format(directory=MARTS_DIR)
        )
        st.stop()
    try:
        con = connection(str(snapshot.directory)).cursor()
    except data.SnapshotError as exc:
        st.error(t("Cannot load the newest export: {error}").format(error=exc))
        st.stop()
    try:
        header(con, snapshot)
        pumps, profile, quality, signals, engine, watch, calendar, btc = st.tabs(
            [
                t("Pumps"),
                t("Profile ±24 h"),
                t("Data quality"),
                t("Signals (paper test)"),
                t("Candidates"),
                t("Monitor"),
                t("Events"),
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
