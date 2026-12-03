-- Deribit DVOL (30-day implied volatility index) daily candles, one row per (currency,
-- trade_date): the candle of trade_date closes at the next midnight UTC.

with source as (

    select * from {{ source('market', 'deribit_dvol_1d') }}

)

select
    symbol as currency,
    epoch_ms((payload->>0)::bigint)::date as trade_date,
    (payload->>1)::double as open_dvol,
    (payload->>2)::double as high_dvol,
    (payload->>3)::double as low_dvol,
    (payload->>4)::double as close_dvol,
    (payload->>0)::bigint as open_time_ms,
    _batch_id,
    _loaded_at
from source
qualify row_number() over (
    partition by symbol, (payload->>0)::bigint
    order by _batch_id desc, _file_row_number desc
) = 1
