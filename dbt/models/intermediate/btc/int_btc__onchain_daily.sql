-- BTC on-chain features per decision day D (docs/btc_track.md, B4b): CoinMetrics' values of
-- day D-2. A day is published about 01:00-03:30 UTC of the next day (source note 164), so
-- the 00:07 run of D has D-2 and not D-1; the 3-hourly decisions of D read the same row. A
-- window needs every metric day of it, else NULL. Exchange flows and supply before the
-- first batch are revised history, not what was known then (source note 164). Unit test:
-- metric days after D-2 change nothing.

{% set lag_days = 2 %}

with calendar as (

    select d::date as metric_date
    from range(
        (select min(metric_date) from {{ ref('stg_btc__coinmetrics_1d') }}),
        (select max(metric_date) from {{ ref('stg_btc__coinmetrics_1d') }}) + 1,
        interval 1 day
    ) as t (d)

),

days as (

    select
        c.metric_date,
        m.mvrv,
        m.realized_price_usd,
        m.supply_btc,
        m.active_addresses,
        m.hash_rate,
        m.exchange_inflow_btc - m.exchange_outflow_btc as exchange_netflow_btc,
        m.exchange_supply_btc
    from calendar as c
    left join {{ ref('stg_btc__coinmetrics_1d') }} as m on m.metric_date = c.metric_date

),

windows as (

    select
        metric_date + {{ lag_days }} as decision_date,
        metric_date as onchain_date,
        mvrv,
        realized_price_usd,
        mvrv / lag(mvrv, 30) over (order by metric_date) - 1 as mvrv_chg_30d,
        {{ btc_metric_window('sum(exchange_netflow_btc)', 'exchange_netflow_btc', 7) }} / supply_btc
            as exch_netflow_7d,
        {{ btc_metric_window('sum(exchange_netflow_btc)', 'exchange_netflow_btc', 30) }} / supply_btc
            as exch_netflow_30d,
        exchange_supply_btc / supply_btc as exch_supply_share,
        exchange_supply_btc / lag(exchange_supply_btc, 30) over (order by metric_date) - 1
            as exch_supply_chg_30d,
        {{ btc_metric_window('avg(active_addresses)', 'active_addresses', 7) }}
            / {{ btc_metric_window('avg(active_addresses)', 'active_addresses', 365) }} - 1 as adr_7d_to_365d,
        {{ btc_metric_window('avg(hash_rate)', 'hash_rate', 30) }}
            / {{ btc_metric_window('avg(hash_rate)', 'hash_rate', 60) }} - 1 as hash_30d_to_60d
    from days

)

select *
from windows
where mvrv is not null
