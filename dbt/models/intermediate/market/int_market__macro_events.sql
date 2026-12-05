-- US macro events with their outcomes (docs/events.md): one row per FOMC decision, CPI
-- release and Employment Situation (NFP) release from 2020 on, the scheduled ones included.
--   CPI / NFP: a release is the day a new month was first published (its first ALFRED
--     vintage) - FRED's own release dates also list days without a new month (seasonal
--     factor revisions, benchmark previews). Dates of the newest schedule after the last
--     release are the scheduled ones; one that passed 3 days ago without a new month was
--     moved or cancelled (or a revision day) and is left out. Both at 08:30 New York time.
--   FOMC: the seed config/fomc_meetings.csv (the statement's day and New York time).
-- Outcomes, as known on the release day:
--   FOMC: the target's upper limit before and after (DFEDTARU changes the day after the
--     decision): rate_change_bp, decision_group hike / cut / hold.
--   CPI: year-on-year rates of CPI and core CPI, not seasonally adjusted (never revised).
--   NFP: the payrolls change of the month, both months as the release published them.
--   All: the 2-year yield's move over the release day (DGS2 of the first day on or after it
--     against the day before; the yield is taken at ~15:30 New York time, after both
--     release times): the market's surprise without a consensus forecast. yield_group:
--     yields_up / yields_down when it moved at least event_yield_move_bp, else flat.
-- event_time_utc: the New York time made UTC with the date's own offset (EST / EDT).

{%- set start = var('events_start') %}
{%- set as_of = var('events_as_of', none) %}
{%- set today = "date '" ~ as_of ~ "'" if as_of else 'current_date' %}
{%- set move = var('event_yield_move_bp') %}

with vintages as (

    select series_id, observation_month, realtime_start, value
    from {{ ref('stg_market__fred_vintages') }}

),

first_published as (

    select series_id, observation_month, min(realtime_start) as release_date
    from vintages
    group by all

),

released as (

    select
        case series_id when 'CPIAUCNS' then 'CPI' else 'NFP' end as event_type,
        release_date as event_date,
        max(observation_month) as ref_month
    from first_published
    where series_id in ('CPIAUCNS', 'PAYEMS') and release_date >= date '{{ start }}'
    group by all

),

scheduled as (

    select
        s.release as event_type,
        s.release_date as event_date,
        null::date as ref_month
    from {{ ref('stg_market__fred_release_dates') }} as s
    inner join (
        select event_type, max(event_date) as last_release from released group by all
    ) as r on r.event_type = s.release
    where s.release_date > r.last_release and s.release_date >= {{ today }} - 3

),

macro as (

    select event_type, event_date, time '08:30' as time_et, ref_month, null::varchar as detail
    from released
    union all
    select event_type, event_date, time '08:30', ref_month, null
    from scheduled
    union all
    select 'FOMC', announce_date, announce_time_et::time, null, kind
    from {{ ref('fomc_meetings') }}
    where announce_date >= date '{{ start }}'

),

events as (

    select
        event_type || '-' || strftime(event_date, '%Y-%m-%d') as event_id,
        event_type,
        event_date,
        timezone('America/New_York', event_date + time_et) as event_time_utc,
        detail,
        ref_month
    from macro

),

-- Values a release published: per series and month, the vintage in force on its day.
wanted as (

    select e.event_id, e.event_date, w.series_id, w.role,
        (e.ref_month - w.months_back * interval 1 month)::date as observation_month
    from events as e
    inner join (values
        ('CPI', 'CPIAUCNS', 'now', 0),
        ('CPI', 'CPIAUCNS', 'year_ago', 12),
        ('CPI', 'CPILFENS', 'now', 0),
        ('CPI', 'CPILFENS', 'year_ago', 12),
        ('NFP', 'PAYEMS', 'now', 0),
        ('NFP', 'PAYEMS', 'month_ago', 1)
    ) as w (event_type, series_id, role, months_back) on w.event_type = e.event_type
    where e.ref_month is not null

),

published as (

    select w.event_id, w.series_id, w.role, v.value
    from wanted as w
    inner join vintages as v
        on v.series_id = w.series_id
        and v.observation_month = w.observation_month
        and v.realtime_start <= w.event_date
    qualify row_number() over (
        partition by w.event_id, w.series_id, w.role order by v.realtime_start desc
    ) = 1

),

releases as (

    select
        event_id,
        max(value) filter (where series_id = 'CPIAUCNS' and role = 'now')
        / max(value) filter (where series_id = 'CPIAUCNS' and role = 'year_ago') - 1
            as cpi_yoy,
        max(value) filter (where series_id = 'CPILFENS' and role = 'now')
        / max(value) filter (where series_id = 'CPILFENS' and role = 'year_ago') - 1
            as core_cpi_yoy,
        max(value) filter (where series_id = 'PAYEMS' and role = 'now')
        - max(value) filter (where series_id = 'PAYEMS' and role = 'month_ago')
            as payrolls_change_k
    from published
    group by event_id

),

fred as (

    select series_id, observation_date, value
    from {{ ref('stg_market__fred_daily') }}
    where series_id in ('DFEDTARU', 'DGS2')

),

daily_outcomes as (

    select
        e.event_id,
        (
            select f.value from fred as f
            where f.series_id = 'DFEDTARU' and f.observation_date < e.event_date
            order by f.observation_date desc limit 1
        ) as rate_upper_before,
        (
            select f.value from fred as f
            where f.series_id = 'DFEDTARU' and f.observation_date > e.event_date
                and f.observation_date <= e.event_date + 7
            order by f.observation_date limit 1
        ) as rate_upper_after,
        (
            select f.value from fred as f
            where f.series_id = 'DGS2' and f.observation_date < e.event_date
                and f.observation_date >= e.event_date - 7
            order by f.observation_date desc limit 1
        ) as dgs2_before,
        (
            select f.value from fred as f
            where f.series_id = 'DGS2' and f.observation_date >= e.event_date
                and f.observation_date <= e.event_date + 5
            order by f.observation_date limit 1
        ) as dgs2_after
    from events as e

),

outcomes as (

    select
        e.*,
        case when e.event_type = 'FOMC' then o.rate_upper_before end as rate_upper_before,
        case when e.event_type = 'FOMC' then o.rate_upper_after end as rate_upper_after,
        case
            when e.event_type = 'FOMC'
                then round((o.rate_upper_after - o.rate_upper_before) * 100)::integer
        end as rate_change_bp,
        r.cpi_yoy,
        r.core_cpi_yoy,
        r.payrolls_change_k::integer as payrolls_change_k,
        round((o.dgs2_after - o.dgs2_before) * 100)::integer as dgs2_change_bp
    from events as e
    left join daily_outcomes as o on o.event_id = e.event_id
    left join releases as r on r.event_id = e.event_id

)

select
    event_id,
    event_type,
    event_date,
    event_time_utc,
    detail,
    ref_month,
    rate_upper_before,
    rate_upper_after,
    rate_change_bp,
    case
        when rate_change_bp > 0 then 'hike'
        when rate_change_bp < 0 then 'cut'
        when rate_change_bp = 0 then 'hold'
    end as decision_group,
    cpi_yoy,
    core_cpi_yoy,
    payrolls_change_k,
    dgs2_change_bp,
    case
        when dgs2_change_bp >= {{ move }} then 'yields_up'
        when dgs2_change_bp <= -{{ move }} then 'yields_down'
        when dgs2_change_bp is not null then 'flat'
    end as yield_group
from outcomes
