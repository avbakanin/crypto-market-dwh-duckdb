{{ config(severity='warn', store_failures_as='table', alias='dq_coinmetrics_price_mismatch') }}

-- CoinMetrics' reference rate of a day (USD at the next midnight UTC) against the spliced
-- BTC close of the day's 23:00 hour (int_btc__price_1h, the source's own price): more than
-- 8 % apart is a shifted day or a wrong unit in one of them (USDT traded up to ~7 % off USD
-- in 2017-2018, a market fact; source note 164).

select
    c.metric_date,
    c.price_usd,
    p.raw_close,
    p.price_source,
    c.price_usd / p.raw_close - 1 as deviation
from {{ ref('stg_btc__coinmetrics_1d') }} as c
inner join {{ ref('int_btc__price_1h') }} as p
    on p.open_time = c.metric_date::timestamptz + interval 23 hour
where abs(c.price_usd / p.raw_close - 1) > 0.08
