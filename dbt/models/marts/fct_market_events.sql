-- The event calendar (docs/events.md): the US macro events with their outcomes
-- (int_market__macro_events) and Deribit's option expiries - the last Friday of each month
-- at 08:00 UTC, detail quarterly in March, June, September and December, monthly otherwise.
-- Expiries are generated from events_start to event_calendar_ahead_days past today.
-- One row per event; past and scheduled alike (the reactions are in
-- fct_market_event_windows once the prices exist).

{%- set as_of = var('events_as_of', none) %}
{%- set today = "date '" ~ as_of ~ "'" if as_of else 'current_date' %}

with months as (

    select unnest(generate_series(
        date '{{ var("events_start") }}',
        {{ today }} + {{ var('event_calendar_ahead_days') }},
        interval 1 month
    ))::date as month_start

),

expiries as (

    select
        month_start,
        last_day(month_start) - ((isodow(last_day(month_start)) + 2) % 7)::integer
            as event_date
    from months

),

calendar as (

    select * from {{ ref('int_market__macro_events') }}
    union all by name
    select
        'OPEX-' || strftime(event_date, '%Y-%m-%d') as event_id,
        'OPEX' as event_type,
        event_date,
        timezone('UTC', event_date + time '08:00') as event_time_utc,
        case when month(event_date) in (3, 6, 9, 12) then 'quarterly' else 'monthly' end
            as detail
    from expiries
    where event_date <= {{ today }} + {{ var('event_calendar_ahead_days') }}

)

-- outcome_text: what the event turned out to be, for the message, the dashboard and the
-- MCP server alike; null until it is known.
select
    *,
    case event_type
        when 'FOMC' then case
            when rate_change_bp = 0 then format('hold {:.2f}%', rate_upper_after)
            when rate_change_bp > 0
                then format('hike {:d}bp to {:.2f}%', rate_change_bp, rate_upper_after)
            when rate_change_bp < 0
                then format('cut {:d}bp to {:.2f}%', -rate_change_bp, rate_upper_after)
        end
        when 'CPI' then case
            when cpi_yoy is not null then format(
                'CPI {:.1f}% y/y, core {:.1f}%', cpi_yoy * 100, core_cpi_yoy * 100
            )
            -- a release without a year-ago month (October 2025 was never published)
            when ref_month is not null then 'CPI y/y n/a'
        end
        when 'NFP' then format('payrolls {:+d}k', payrolls_change_k)
        when 'OPEX' then detail
    end as outcome_text
from calendar
