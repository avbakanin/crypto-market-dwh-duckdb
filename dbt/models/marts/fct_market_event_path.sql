-- The price path around each event (docs/events.md): one row per (event, symbol, hour
-- offset) from -24 to +72, the return from the anchor (the open of the event's hour) to
-- the open of the hour at the offset - offset 0 is 0. Offsets whose hour does not exist
-- yet (a recent event) are absent. For the dashboard's average path.

{%- set symbols = var('event_symbols') %}

with events as (

    select event_id, date_trunc('hour', event_time_utc) as anchor_time
    from {{ ref('fct_market_events') }}

),

klines as (

    select symbol, open_time, open_price::double as open_price
    from {{ ref('int_um__klines_1h') }}
    where symbol in ({% for s in symbols %}'{{ s }}'{% if not loop.last %}, {% endif %}{% endfor %})

),

points as (

    select
        e.event_id,
        k.symbol,
        o.offset_hours,
        k.open_price
    from events as e
    cross join (select unnest(range(-24, 73)) as offset_hours) as o
    inner join klines as k on k.open_time = e.anchor_time + o.offset_hours * interval 1 hour

)

select
    p.event_id,
    p.symbol,
    p.offset_hours,
    p.open_price / a.open_price - 1 as ret_from_anchor
from points as p
inner join points as a
    on a.event_id = p.event_id and a.symbol = p.symbol and a.offset_hours = 0
