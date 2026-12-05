-- CoinMetrics Community daily on-chain metrics of BTC, one row per metric day (the day's
-- values; published about 01:00-03:30 UTC of the next day). The first value seen of a day
-- is kept (a day is extracted once).

with source as (

    select * from {{ source('coinmetrics', 'coinmetrics_btc_1d') }}

),

latest as (

    select *
    from source
    qualify row_number() over (
        partition by payload->>'time'
        order by _batch_id asc, _file_row_number asc
    ) = 1

)

select
    (payload->>'time')[1:10]::date as metric_date,
    (payload->>'PriceUSD')::double as price_usd,
    (payload->>'CapMrktCurUSD')::double as market_cap_usd,
    (payload->>'CapMVRVCur')::double as mvrv,
    (payload->>'CapMrktCurUSD')::double / nullif((payload->>'CapMVRVCur')::double, 0)
        as realized_cap_usd,
    (payload->>'PriceUSD')::double / nullif((payload->>'CapMVRVCur')::double, 0)
        as realized_price_usd,
    (payload->>'SplyCur')::double as supply_btc,
    (payload->>'AdrActCnt')::double as active_addresses,
    (payload->>'HashRate')::double as hash_rate,
    (payload->>'FlowInExNtv')::double as exchange_inflow_btc,
    (payload->>'FlowOutExNtv')::double as exchange_outflow_btc,
    (payload->>'SplyExNtv')::double as exchange_supply_btc,
    payload->>'FlowInExNtv-status' as flow_status,
    _batch_id,
    _loaded_at
from latest
