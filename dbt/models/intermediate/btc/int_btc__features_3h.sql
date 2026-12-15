-- BTC intraday features per decision hour T = 00, 03, .., 21 UTC (docs/btc_track.md): what
-- the run at T:07 has, the hourly candles up to the one of T-1h (it closes at T). Read on a
-- dense hourly grid: a window needs every one of its hours, else NULL. The perpetual's
-- premium, taker flow, volume, open interest and funding start 2020. The daily features of
-- the day (int_btc__features_daily, decision_date = T's date) are known at T too and are
-- joined by the reader. Unit test: hours from T on change nothing.

{% set lags = [1, 3, 6, 12, 24, 72] %}

with grid as (

    select h as open_time
    from range(
        (select min(open_time) from {{ ref('int_btc__price_1h') }}),
        (select max(open_time) from {{ ref('int_btc__price_1h') }}) + interval 1 hour,
        interval 1 hour
    ) as t (h)

),

hours as (

    select
        g.open_time,
        p.close_price,
        p.high_price,
        p.low_price,
        p.quote_volume,
        p.taker_buy_quote_volume,
        pi.close_premium,
        m.open_interest,
        m.open_interest_usdt
    from grid as g
    left join {{ ref('int_btc__price_1h') }} as p on p.open_time = g.open_time
    left join {{ ref('int_um__premium_index_1h') }} as pi
        on pi.symbol = 'BTCUSDT' and pi.open_time = g.open_time
    -- The snapshot at the candle's open, an hour before T: the one at T may not be
    -- published at T:07 (the daily features take D-1 23:00 for the same reason).
    left join {{ ref('int_um__metrics_1h') }} as m
        on m.contract_symbol = 'BTCUSDT' and m.snapshot_time = g.open_time

),

features as (

    select
        open_time + interval 1 hour as decision_time,
        open_time as feature_hour,
        close_price,
        {% for k in lags %}
        close_price / lag(close_price, {{ k }}) over (order by open_time) - 1 as ret_{{ k }}h,
        {% endfor %}
        sqrt({{ btc_hours_window('sum(log_return * log_return)', 'log_return', 24) }}) as rv_24h,
        sqrt({{ btc_hours_window('sum(log_return * log_return)', 'log_return', 720) }} / 30)
            as rv_30d_daily,
        close_price / {{ btc_hours_window('avg(close_price)', 'close_price', 24) }} - 1 as close_to_sma24h,
        close_price / {{ btc_hours_window('avg(close_price)', 'close_price', 168) }} - 1
            as close_to_sma168h,
        (close_price - {{ btc_hours_window('min(low_price)', 'low_price', 24) }})
            / nullif(
                {{ btc_hours_window('max(high_price)', 'high_price', 24) }}
                - {{ btc_hours_window('min(low_price)', 'low_price', 24) }}, 0
            ) as range_pos_24h,
        close_premium as premium_1h,
        {{ btc_hours_window('avg(close_premium)', 'close_premium', 24) }} as premium_24h,
        {{ btc_hours_window('sum(taker_buy_quote_volume)', 'quote_volume', 3) }}
            / nullif({{ btc_hours_window('sum(quote_volume)', 'quote_volume', 3) }}, 0)
            as taker_buy_share_3h,
        {{ btc_hours_window('sum(taker_buy_quote_volume)', 'quote_volume', 24) }}
            / nullif({{ btc_hours_window('sum(quote_volume)', 'quote_volume', 24) }}, 0)
            as taker_buy_share_24h,
        {{ btc_hours_window('avg(quote_volume)', 'quote_volume', 3) }}
            / nullif({{ btc_hours_window('avg(quote_volume)', 'quote_volume', 720) }}, 0)
            as volume_ratio_3h,
        open_interest_usdt / lag(open_interest_usdt, 3) over (order by open_time) - 1 as oi_chg_3h,
        open_interest_usdt / lag(open_interest_usdt, 24) over (order by open_time) - 1
            as oi_chg_24h,
        -- In coins: the USDT value moves with the price, so a fall hides new positions.
        open_interest / nullif(lag(open_interest, 24) over (order by open_time), 0) - 1
            as oi_coins_chg_24h
    from (
        select
            *,
            ln(close_price / lag(close_price) over (order by open_time)) as log_return
        from hours
    ) as h

)

select
    f.decision_time,
    f.decision_time::date as decision_date,
    f.feature_hour,
    hour(f.decision_time) as hour_of_day,
    isodow(f.decision_time) as weekday,
    {% for k in lags %}
    f.ret_{{ k }}h,
    {% endfor %}
    f.rv_24h,
    f.rv_24h / nullif(f.rv_30d_daily, 0) as rv_24h_to_30d,
    f.close_to_sma24h,
    f.close_to_sma168h,
    f.range_pos_24h,
    f.premium_1h,
    f.premium_24h,
    f.taker_buy_share_3h,
    f.taker_buy_share_24h,
    f.volume_ratio_3h,
    f.oi_chg_3h,
    f.oi_chg_24h,
    f.oi_coins_chg_24h,
    -- The rate of the last settlement at or before T (00, 08, 16 UTC), within a day.
    case when r.funding_hour > f.decision_time - interval 1 day then r.funding_rate end
        as funding_last
from features as f
asof left join {{ ref('int_um__funding_rate') }} as r
    on r.contract_symbol = 'BTCUSDT' and f.decision_time >= r.funding_hour
where hour(f.decision_time) % 3 = 0
    and f.close_price is not null
