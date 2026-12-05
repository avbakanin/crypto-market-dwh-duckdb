-- ALFRED vintages of the macro releases' series (CPIAUCNS, CPILFENS, PAYEMS): one row per
-- (series, month, realtime_start) with a value - the value of the month as published from
-- realtime_start on, until the month's next vintage. "." (no value) is left out.

with source as (

    select * from {{ source('market', 'fred_vintages') }}

)

select
    symbol as series_id,
    (payload->>'date')::date as observation_month,
    (payload->>'realtime_start')::date as realtime_start,
    (payload->>'value')::double as value,
    _batch_id,
    _loaded_at
from source
where coalesce(payload->>'value', '') not in ('', '.')
qualify row_number() over (
    partition by symbol, payload->>'date', payload->>'realtime_start'
    order by _batch_id desc, _file_row_number desc
) = 1
