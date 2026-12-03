-- USD-M premium index per (contract, UTC day): the mean of the hourly closes, the close of
-- the day's last hour, the day's range, and the hours present. Hours without samples (a
-- delisted contract's idle tail) are left out. Live: the API tail has the hours of D-1
-- by the 00:07 run of D.
-- Incremental: a run recomputes, from all their hours, the (contract, day) pairs with an
-- hour of a batch newer than the newest of its source here (_archive_batch_id and
-- _api_batch_id: the newest batch of each source among the day's hours). A day never loses
-- its sampled hours: an archive hour replacing an API hour has the same sample count
-- (tests/um/assert_um_premium_archive_matches_api.sql), so no pair has to be dropped.
{{ config(
    materialized='incremental',
    unique_key=['symbol', 'trade_date'],
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

with hours as (

    select * from {{ ref('int_um__premium_index_1h') }} as h
    where sample_count > 0
    {% if is_incremental() %}
        and (h.symbol, h.open_time::date) in (
            select distinct symbol, open_time::date
            from {{ ref('int_um__premium_index_1h') }}
            where (source = 'archive'
                    and _batch_id > (select coalesce(max(_archive_batch_id), '') from {{ this }}))
                or (source = 'api'
                    and _batch_id > (select coalesce(max(_api_batch_id), '') from {{ this }}))
        )
    {% endif %}

)

select
    symbol,
    open_time::date as trade_date,
    count(*) as hours_present,
    -- The exact decimal sum, then double: a double sum depends on the order of the
    -- parallel aggregation (1 ulp), and an incremental day must equal a rebuilt one.
    sum(close_premium)::double / count(*) as premium_mean,
    arg_max(close_premium, open_time) as premium_close,
    min(low_premium) as premium_low,
    max(high_premium) as premium_high,
    max(_batch_id) filter (where source = 'archive') as _archive_batch_id,
    max(_batch_id) filter (where source = 'api') as _api_batch_id
from hours
group by all
