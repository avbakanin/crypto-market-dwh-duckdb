-- Bitstamp BTC/USD hourly candles, one row per open_time (docs/btc_track.md).

with source as (

    select * from {{ source('bitstamp', 'bitstamp_btcusd_1h') }}

)

select
    to_timestamp((payload->>'timestamp')::bigint) as open_time,
    (payload->>'open')::decimal(38, 8) as open_price,
    (payload->>'high')::decimal(38, 8) as high_price,
    (payload->>'low')::decimal(38, 8) as low_price,
    (payload->>'close')::decimal(38, 8) as close_price,
    (payload->>'volume')::decimal(38, 8) as base_volume,
    (payload->>'timestamp')::bigint * 1000 as open_time_ms,
    _batch_id,
    _loaded_at
from source
qualify row_number() over (
    partition by (payload->>'timestamp')::bigint
    order by _batch_id desc, _file_row_number desc
) = 1
