-- BTC hourly candles from 2015 to now, one row per hour that traded (docs/btc_track.md):
-- the perpetual (int_um__klines_1h) where it has the hour, else Binance spot BTCUSDT, else
-- Bitstamp BTC/USD (`price_source`). Prices are back-adjusted like a futures roll: an older
-- source is multiplied by the median close ratio of the next source to it over that
-- source's first {{ var('btc_splice_days', 30) }} days, so a switch invents no return and
-- the newest prices are the perpetual's. raw_close is the source's own price. Volumes are
-- the perpetual's only (the other venues' are not comparable with it).

{% set splice_days = var('btc_splice_days', 30) %}

with perp as (

    select
        open_time,
        open_price::double as open_price,
        high_price::double as high_price,
        low_price::double as low_price,
        close_price::double as close_price,
        quote_volume::double as quote_volume,
        taker_buy_quote_volume::double as taker_buy_quote_volume,
        trade_count,
        'perp' as price_source,
        1 as source_rank
    from {{ ref('int_um__klines_1h') }}
    where symbol = 'BTCUSDT' and trade_count > 0

),

spot as (

    select
        open_time,
        open_price::double as open_price,
        high_price::double as high_price,
        low_price::double as low_price,
        close_price::double as close_price,
        null::double as quote_volume,
        null::double as taker_buy_quote_volume,
        null::bigint as trade_count,
        'spot' as price_source,
        2 as source_rank
    from {{ ref('stg_btc__spot_klines_1h') }}
    -- 43 candles from 2018-02-09 open at :28:14.789 (Binance restarted its grid after
    -- the maintenance of 2018-02-08): off the hour, left to Bitstamp.
    where trade_count > 0 and open_time_ms % 3600000 = 0

),

bitstamp as (

    select
        open_time,
        open_price::double as open_price,
        high_price::double as high_price,
        low_price::double as low_price,
        close_price::double as close_price,
        null::double as quote_volume,
        null::double as taker_buy_quote_volume,
        null::bigint as trade_count,
        'bitstamp' as price_source,
        3 as source_rank
    from {{ ref('stg_btc__bitstamp_1h') }}

),

-- Close ratio of a newer source to an older one over the newer source's first days.
perp_to_spot as (

    select median(perp.close_price / spot.close_price) as ratio
    from perp
    inner join spot on perp.open_time = spot.open_time
    where perp.open_time < (select min(open_time) from perp) + interval {{ splice_days }} day

),

spot_to_bitstamp as (

    select median(spot.close_price / bitstamp.close_price) as ratio
    from spot
    inner join bitstamp on spot.open_time = bitstamp.open_time
    where spot.open_time < (select min(open_time) from spot) + interval {{ splice_days }} day

),

factors as (

    select 'perp' as price_source, 1.0::double as splice_factor
    union all
    select 'spot', (select ratio from perp_to_spot)
    union all
    select 'bitstamp', (select ratio from perp_to_spot) * (select ratio from spot_to_bitstamp)

),

candles as (

    select * from perp
    union all
    select * from spot
    union all
    select * from bitstamp

),

chosen as (

    select * from candles
    qualify row_number() over (partition by open_time order by source_rank) = 1

)

select
    chosen.open_time,
    epoch_ms(chosen.open_time) as open_time_ms,
    chosen.price_source,
    chosen.open_price * factors.splice_factor as open_price,
    chosen.high_price * factors.splice_factor as high_price,
    chosen.low_price * factors.splice_factor as low_price,
    chosen.close_price * factors.splice_factor as close_price,
    chosen.close_price as raw_close,
    factors.splice_factor,
    chosen.quote_volume,
    chosen.taker_buy_quote_volume,
    chosen.trade_count
from chosen
inner join factors on chosen.price_source = factors.price_source
