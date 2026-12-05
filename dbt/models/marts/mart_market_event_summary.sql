-- What usually happens around an event type (docs/events.md): one row per (event type,
-- grouping, group, symbol) over the past events whose 24-hour window is complete, against
-- the baseline windows of the same events (fct_market_event_windows).
-- Groupings: all; decision (FOMC hike / cut / hold); yields (the 2-year yield's move over
-- the day: yields_up / yields_down / flat); detail (OPEX quarterly / monthly).
-- Size of the move: medians of |return| and of the range, event and baseline, and their
-- ratio. Direction: share of 24-hour rises, median 24-hour return and its 95 % interval
-- from order statistics (ranks n/2 -+ 0.98 sqrt(n), the binomial interval of the median;
-- distribution-free), only from 10 events. Survival of an isolated position over 24 hours:
-- share of windows whose MAE stays above -(1/L - maintenance margin), as research/
-- event_study.py; event and baseline.

{%- set mm = var('maintenance_margin_rate') %}
{%- set levels = var('leverage_levels') %}

with events as (

    select event_id, event_type, decision_group, yield_group, detail
    from {{ ref('fct_market_events') }}

),

complete as (

    select event_id, symbol
    from {{ ref('fct_market_event_windows') }}
    where window_kind = 'event' and ret_24h is not null and mae_long_24h is not null

),

windows as (

    select w.*, e.event_type, e.decision_group, e.yield_group, e.detail
    from {{ ref('fct_market_event_windows') }} as w
    inner join complete as c on c.event_id = w.event_id and c.symbol = w.symbol
    inner join events as e on e.event_id = w.event_id

),

grouped as (

    select *, 'all' as grouping, 'all' as group_value from windows
    union all
    select *, 'decision', decision_group from windows
    where event_type = 'FOMC' and decision_group is not null
    union all
    select *, 'yields', yield_group from windows
    where event_type <> 'OPEX' and yield_group is not null
    union all
    select *, 'detail', detail from windows
    where event_type = 'OPEX'

),

ranked as (

    select
        *,
        row_number() over (
            partition by event_type, grouping, group_value, symbol, window_kind
            order by ret_24h
        ) as rank_24h,
        count(ret_24h) over (
            partition by event_type, grouping, group_value, symbol, window_kind
        ) as n_24h
    from grouped

),

stats as (

    select
        event_type,
        grouping,
        group_value,
        symbol,
        count(*) filter (where window_kind = 'event') as n_events,
        count(*) filter (where window_kind = 'baseline') as n_baseline,
        median(abs(ret_1h)) filter (where window_kind = 'event') as abs_ret_1h,
        median(abs(ret_1h)) filter (where window_kind = 'baseline') as base_abs_ret_1h,
        median(abs(ret_4h)) filter (where window_kind = 'event') as abs_ret_4h,
        median(abs(ret_4h)) filter (where window_kind = 'baseline') as base_abs_ret_4h,
        median(abs(ret_24h)) filter (where window_kind = 'event') as abs_ret_24h,
        median(abs(ret_24h)) filter (where window_kind = 'baseline') as base_abs_ret_24h,
        median(range_24h) filter (where window_kind = 'event') as range_24h,
        median(range_24h) filter (where window_kind = 'baseline') as base_range_24h,
        avg((ret_24h > 0)::integer) filter (where window_kind = 'event') as up_share_24h,
        avg((ret_24h > 0)::integer) filter (where window_kind = 'baseline') as base_up_share_24h,
        median(ret_pre_24h) filter (where window_kind = 'event') as ret_pre_24h,
        median(ret_4h) filter (where window_kind = 'event') as ret_4h,
        median(ret_24h) filter (where window_kind = 'event') as ret_24h,
        max(ret_24h) filter (
            where window_kind = 'event'
            and rank_24h = greatest(1, floor(n_24h / 2 - 0.98 * sqrt(n_24h)))
        ) as ret_24h_low,
        max(ret_24h) filter (
            where window_kind = 'event'
            and rank_24h = least(n_24h, ceil(n_24h / 2 + 1 + 0.98 * sqrt(n_24h)))
        ) as ret_24h_high,
        median(ret_72h) filter (where window_kind = 'event') as ret_72h,
        count(ret_72h) filter (where window_kind = 'event') as n_72h
        {%- for lev in levels %},
        avg((mae_long_24h > -(1.0 / {{ lev }} - {{ mm }}))::integer)
            filter (where window_kind = 'event') as survive_long_{{ lev }}x,
        avg((mae_long_24h > -(1.0 / {{ lev }} - {{ mm }}))::integer)
            filter (where window_kind = 'baseline') as base_survive_long_{{ lev }}x,
        avg((mae_short_24h > -(1.0 / {{ lev }} - {{ mm }}))::integer)
            filter (where window_kind = 'event') as survive_short_{{ lev }}x,
        avg((mae_short_24h > -(1.0 / {{ lev }} - {{ mm }}))::integer)
            filter (where window_kind = 'baseline') as base_survive_short_{{ lev }}x
        {%- endfor %}
    from ranked
    group by all

)

select
    * exclude (ret_24h_low, ret_24h_high),
    abs_ret_4h / nullif(base_abs_ret_4h, 0) as ratio_abs_ret_4h,
    abs_ret_24h / nullif(base_abs_ret_24h, 0) as ratio_abs_ret_24h,
    range_24h / nullif(base_range_24h, 0) as ratio_range_24h,
    case when n_events >= 10 then ret_24h_low end as ret_24h_low,
    case when n_events >= 10 then ret_24h_high end as ret_24h_high
from stats
