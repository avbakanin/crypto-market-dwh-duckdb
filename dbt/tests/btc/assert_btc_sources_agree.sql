-- The sources spliced into int_btc__price_1h agree where they overlap (docs/btc_track.md):
-- per day, the median hourly close of the newer source against the older one, after the
-- splice factor. Within 2.5 % over the days the factor is taken from (a wrong factor or a
-- shifted series; Binance spot ran up to 2.1 % off Bitstamp in its first weeks of 2017-08),
-- within 8 % on any day (a wrong pair or unit; USDT traded up to ~7 %
-- off USD against Bitstamp in 2017-2018, a market fact, not an error).

{% set splice_days = var('btc_splice_days', 30) %}

with prices as (

    select price_source, splice_factor
    from {{ ref('int_btc__price_1h') }}
    group by all

),

perp as (

    select open_time, close_price::double as close_price
    from {{ ref('int_um__klines_1h') }}
    where symbol = 'BTCUSDT' and trade_count > 0

),

spot as (

    select open_time, close_price::double as close_price
    from {{ ref('stg_btc__spot_klines_1h') }}
    where trade_count > 0 and open_time_ms % 3600000 = 0

),

bitstamp as (

    select open_time, close_price::double as close_price
    from {{ ref('stg_btc__bitstamp_1h') }}

),

pairs as (

    select
        'perp/spot' as pair,
        perp.open_time,
        perp.open_time < (select min(open_time) from perp) + interval {{ splice_days }} day
            as in_splice_window,
        perp.close_price / (spot.close_price * (select splice_factor from prices where price_source = 'spot'))
            as ratio
    from perp
    inner join spot on perp.open_time = spot.open_time

    union all

    select
        'spot/bitstamp',
        spot.open_time,
        spot.open_time < (select min(open_time) from spot) + interval {{ splice_days }} day,
        spot.close_price * (select splice_factor from prices where price_source = 'spot')
        / (bitstamp.close_price * (select splice_factor from prices where price_source = 'bitstamp'))
    from spot
    inner join bitstamp on spot.open_time = bitstamp.open_time

),

days as (

    select
        pair,
        open_time::date as trade_date,
        bool_and(in_splice_window) as in_splice_window,
        median(ratio) - 1 as deviation
    from pairs
    group by all

)

select *
from days
where abs(deviation) > case when in_splice_window then 0.025 else 0.08 end
