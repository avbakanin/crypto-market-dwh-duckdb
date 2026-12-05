-- What a BTCUSDT position opened after a decision earns (docs/btc_track.md), per (cadence,
-- decision_time, horizon_hours). Cadence 1d: decision D 00:00 (the 00:07 run), horizons 1,
-- 3, 7, 14 days; cadence 3h: decision T = 00, 03, .., 21 UTC, horizons 4, 12, 24 hours.
-- Entry: the open of the hour after T (T+1h); exit: the open of entry + horizon, or of the
-- next hour that traded within a day (gaps of 2019); none: no row. Prices are the spliced,
-- back-adjusted candles (int_btc__price_1h), so a return across a source switch is real.
-- Costs as fct_um_forward_returns: taker 5 bps a side plus slippage max(2 bps, sqrt
-- impact of $10k); BTC's impact is below the floor on every day of the perpetual, so the
-- round trip is 14 bps, also before it. Funding: rates settled in (entry, exit], paid by
-- the long; none before the perpetual (`era` <> 'perp', funding_return 0). MAE / MFE: the
-- lows and highs of the hours from entry to before exit. max_leverage_*: the highest
-- isolated leverage the MAE did not liquidate, 1 / (1 % maintenance - MAE).

{% set taker_fee = 0.0005 %}
{% set slippage = 0.0002 %}
{% set maintenance = 0.01 %}

{% set horizons = [4, 12, 24, 72, 168, 336] %}

-- A dense hourly grid: the path of a horizon is a window of its rows (an hour missing in
-- every source has no low or high, and the exit is the first traded hour from the target,
-- so the window to the target holds the same candles as the hours from entry to exit);
-- funding is a running sum of the settlements up to each hour.
with grid as (

    select
        g.open_time,
        p.open_price,
        p.low_price,
        p.high_price,
        p.price_source,
        sum(coalesce(r.funding_rate, 0)::double) over (order by g.open_time) as funding_to_hour,
        first_value(case when p.open_price is not null then g.open_time end ignore nulls) over (
            order by g.open_time rows between current row and 23 following
        ) as next_traded_time
        {% for h in horizons %},
        min(p.low_price) over (
            order by g.open_time rows between current row and {{ h - 1 }} following
        ) as path_low_{{ h }},
        max(p.high_price) over (
            order by g.open_time rows between current row and {{ h - 1 }} following
        ) as path_high_{{ h }}
        {% endfor %}
    from range(
        (select min(open_time) from {{ ref('int_btc__price_1h') }}),
        (select max(open_time) from {{ ref('int_btc__price_1h') }}) + interval 1 hour,
        interval 1 hour
    ) as g (open_time)
    left join {{ ref('int_btc__price_1h') }} as p on p.open_time = g.open_time
    left join {{ ref('int_um__funding_rate') }} as r
        on r.contract_symbol = 'BTCUSDT' and r.funding_hour = g.open_time

),

decisions as (

    select '1d' as cadence, decision_date::timestamptz as decision_time, h.horizon_hours
    from {{ ref('int_btc__features_daily') }}
    cross join (values (24), (72), (168), (336)) as h (horizon_hours)

    union all

    select '3h', decision_time, h.horizon_hours
    from {{ ref('int_btc__features_3h') }}
    cross join (values (4), (12), (24)) as h (horizon_hours)

),

exits as (

    select
        d.cadence,
        d.decision_time,
        d.horizon_hours,
        e.open_time as entry_time,
        e.open_price as entry_price,
        e.price_source as era,
        e.open_time + to_hours(d.horizon_hours) as target_time,
        x.open_time as exit_time,
        x.open_price as exit_price,
        x.funding_to_hour - e.funding_to_hour as funding_in_trade,
        case d.horizon_hours
            {% for h in horizons %}when {{ h }} then e.path_low_{{ h }} {% endfor %}
        end as path_low,
        case d.horizon_hours
            {% for h in horizons %}when {{ h }} then e.path_high_{{ h }} {% endfor %}
        end as path_high
    from decisions as d
    inner join grid as e
        on e.open_time = d.decision_time + interval 1 hour and e.open_price is not null
    inner join grid as t on t.open_time = e.open_time + to_hours(d.horizon_hours)
    inner join grid as x on x.open_time = t.next_traded_time

),

returns as (

    select
        x.cadence,
        x.decision_time,
        x.decision_time::date as decision_date,
        x.horizon_hours,
        x.entry_time,
        x.exit_time,
        case when x.exit_time = x.target_time then 'target' else 'next_hour' end as exit_reason,
        x.era,
        x.entry_price,
        x.exit_price,
        x.exit_price / x.entry_price - 1 as gross_return,
        case when x.era = 'perp' then x.funding_in_trade else 0 end as funding_return,
        2 * ({{ taker_fee }} + {{ slippage }}) as cost_return,
        x.path_low / x.entry_price - 1 as mae_long,
        x.path_high / x.entry_price - 1 as mfe_long,
        1 - x.path_high / x.entry_price as mae_short,
        1 - x.path_low / x.entry_price as mfe_short
    from exits as x

)

select
    *,
    gross_return - funding_return - cost_return as net_return_long,
    -gross_return + funding_return - cost_return as net_return_short,
    1 / ({{ maintenance }} - mae_long) as max_leverage_long,
    1 / ({{ maintenance }} - mae_short) as max_leverage_short
from returns
