-- Stablecoin circulation in USD per day (DefiLlama), the sum over every peg, one row per
-- day.

with source as (

    select * from {{ source('market', 'defillama_stablecoins_1d') }}

),

latest as (

    select *
    from source
    qualify row_number() over (
        partition by (payload->>'date')::bigint
        order by _batch_id desc, _file_row_number desc
    ) = 1

)

select
    to_timestamp((payload->>'date')::bigint)::date as trade_date,
    (
        select sum(p.value::double)
        from json_each(latest.payload->'totalCirculatingUSD') as p
    ) as stablecoins_usd,
    (payload->'totalCirculatingUSD'->>'peggedUSD')::double as stablecoins_pegged_usd,
    (payload->>'date')::bigint as date_s,
    _batch_id,
    _loaded_at
from latest
