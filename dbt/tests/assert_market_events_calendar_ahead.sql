{{ config(severity='warn', store_failures_as='table', alias='dq_market_events_calendar_stale') }}

-- Every event type has its next event within 60 days (the longest gap of each is ~7
-- weeks). A finding: the FOMC seed needs the next year's schedule (config/
-- fomc_meetings.csv), or the FRED schedule has stopped coming (extract_events).

with ahead as (

    select event_type, min(event_time_utc) as next_event
    from {{ ref('fct_market_events') }}
    where event_time_utc > now()
    group by event_type

)

select t.event_type, a.next_event
from (values ('FOMC'), ('CPI'), ('NFP'), ('OPEX')) as t (event_type)
left join ahead as a on a.event_type = t.event_type
where a.next_event is null or a.next_event > now() + interval 60 day
