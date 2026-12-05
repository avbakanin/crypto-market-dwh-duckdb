-- BTC daily UTC bars from the spliced hourly candles (int_btc__price_1h), one row per day
-- that traded. `hours` < 24: a gap in every source (Binance maintenance) or the day still
-- running; `perp_hours` = 24: the whole day is the traded instrument.

select
    open_time::date as trade_date,
    arg_min(open_price, open_time) as open_price,
    max(high_price) as high_price,
    min(low_price) as low_price,
    arg_max(close_price, open_time) as close_price,
    count(*) as hours,
    count(*) filter (where price_source = 'perp') as perp_hours,
    arg_max(price_source, open_time) as price_source,
    case when count(*) filter (where price_source = 'perp') = count(*)
        then sum(quote_volume) end as quote_volume,
    case when count(*) filter (where price_source = 'perp') = count(*)
        then sum(taker_buy_quote_volume) end as taker_buy_quote_volume
from {{ ref('int_btc__price_1h') }}
group by open_time::date
