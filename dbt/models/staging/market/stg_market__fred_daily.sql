-- FRED daily observations, one row per (series, observation_date) with a value: market
-- holidays (an empty value) are left out.

with source as (

    select * from {{ source('market', 'fred_daily') }}

)

select
    symbol as series_id,
    (payload->>'observation_date')::date as observation_date,
    (payload->>'value')::double as value,
    _batch_id,
    _loaded_at
from source
where coalesce(payload->>'value', '') not in ('', '.')
qualify row_number() over (
    partition by symbol, payload->>'observation_date'
    order by _batch_id desc, _file_row_number desc
) = 1
