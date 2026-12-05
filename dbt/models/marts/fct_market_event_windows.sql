-- Price reaction to each event and the same windows on ordinary days (docs/events.md): one
-- row per (event, symbol, window): window_kind 'event' at the event, 'baseline' at the same
-- UTC hour on the nearest event_baseline_days earlier weekdays (Monday-Friday) on which no
-- event of the calendar happened, any type. Symbols: var event_symbols (USD-M perpetuals).
-- The anchor is the start of the event's hour (an 08:30 New York release: 30 minutes
-- before it); price_anchor is that hour's open. Returns from the anchor to the close of
-- hour h (1, 4, 24, 72); ret_pre_24h from 24 hours before the anchor to it. range_h: high
-- minus low over the first h hours over price_anchor; mae_long_24h / mae_short_24h: the
-- worst move against a long (lowest low) and a short (highest high) over 24 hours, as the
-- side's return. A measure is null unless every hour it reads exists (a recent event has
-- no 72-hour return yet).

{%- set symbols = var('event_symbols') %}
{%- set baseline_days = var('event_baseline_days') %}

with events as (

    select event_id, date_trunc('hour', event_time_utc) as anchor_time
    from {{ ref('fct_market_events') }}

),

event_days as (

    select distinct anchor_time::date as day from events

),

symbols as (

    select unnest([{% for s in symbols %}'{{ s }}'{% if not loop.last %}, {% endif %}{% endfor %}])
        as symbol

),

klines as (

    select
        symbol,
        open_time,
        open_price::double as open_price,
        high_price::double as high_price,
        low_price::double as low_price,
        close_price::double as close_price
    from {{ ref('int_um__klines_1h') }}
    where symbol in (select symbol from symbols)

),

-- Twice the days needed, so that weekends and event days leave enough.
baseline_candidates as (

    select
        e.event_id,
        e.anchor_time - k.days_back * interval 1 day as anchor_time,
        k.days_back
    from events as e
    cross join (select unnest(range(1, {{ 2 * baseline_days + 1 }})) as days_back) as k

),

baselines as (

    select event_id, anchor_time
    from baseline_candidates
    where isodow(anchor_time) <= 5
        and anchor_time::date not in (select day from event_days)
    qualify row_number() over (partition by event_id order by days_back) <= {{ baseline_days }}

),

anchors as (

    select event_id, 'event' as window_kind, anchor_time from events
    union all
    select event_id, 'baseline', anchor_time from baselines

),

hours as (

    select
        a.event_id,
        s.symbol,
        a.window_kind,
        a.anchor_time,
        o.offset_hours,
        k.open_price,
        k.high_price,
        k.low_price,
        k.close_price
    from anchors as a
    cross join symbols as s
    cross join (select unnest(range(-24, 72)) as offset_hours) as o
    inner join klines as k
        on k.symbol = s.symbol
        and k.open_time = a.anchor_time + o.offset_hours * interval 1 hour

),

windows as (

    select
        event_id,
        symbol,
        window_kind,
        anchor_time,
        max(open_price) filter (where offset_hours = 0) as price_anchor,
        max(open_price) filter (where offset_hours = -24) as price_before_24h,
        max(close_price) filter (where offset_hours = 0) as close_1h,
        max(close_price) filter (where offset_hours = 3) as close_4h,
        max(close_price) filter (where offset_hours = 23) as close_24h,
        max(close_price) filter (where offset_hours = 71) as close_72h,
        count(*) filter (where offset_hours between 0 and 3) as hours_4h,
        max(high_price) filter (where offset_hours between 0 and 3) as high_4h,
        min(low_price) filter (where offset_hours between 0 and 3) as low_4h,
        count(*) filter (where offset_hours between 0 and 23) as hours_24h,
        max(high_price) filter (where offset_hours between 0 and 23) as high_24h,
        min(low_price) filter (where offset_hours between 0 and 23) as low_24h
    from hours
    group by all
    having count(*) filter (where offset_hours = 0) = 1  -- the anchor hour exists

)

select
    event_id,
    symbol,
    window_kind,
    anchor_time,
    price_anchor,
    price_anchor / price_before_24h - 1 as ret_pre_24h,
    close_1h / price_anchor - 1 as ret_1h,
    close_4h / price_anchor - 1 as ret_4h,
    close_24h / price_anchor - 1 as ret_24h,
    close_72h / price_anchor - 1 as ret_72h,
    case when hours_4h = 4 then (high_4h - low_4h) / price_anchor end as range_4h,
    case when hours_24h = 24 then (high_24h - low_24h) / price_anchor end as range_24h,
    case when hours_24h = 24 then low_24h / price_anchor - 1 end as mae_long_24h,
    case when hours_24h = 24 then 1 - high_24h / price_anchor end as mae_short_24h
from windows
