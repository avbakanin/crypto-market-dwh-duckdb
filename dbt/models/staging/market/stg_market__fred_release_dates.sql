-- The release schedule of CPI and NFP as of the newest snapshot (ingestion/extract_events.py
-- writes every list when one changes): one row per (release, date), past and scheduled.
-- A date of an older snapshot that the newest one lacks was moved or cancelled.

with source as (

    select * from {{ source('market', 'fred_release_dates') }}

)

select
    symbol as release,
    (payload->>'release_id')::integer as release_id,
    (payload->>'date')::date as release_date,
    _batch_id,
    _loaded_at
from source
qualify _batch_id = max(_batch_id) over (partition by symbol)
