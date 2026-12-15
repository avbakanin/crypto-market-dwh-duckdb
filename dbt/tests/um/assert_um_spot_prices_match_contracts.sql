{{ config(severity='warn', store_failures_as='table', alias='dq_um_spot_price_mismatch') }}

-- Warn: days both the contract and its spot pair traded, with closes more than 10 % apart
-- (price_matches false): a reused spot symbol, a redenomination, a wrong multiplier.
-- Features leave these days out; the table says which they are.
-- Not a finding: a day whose last hourly candle of the contract has no trades. The contract
-- stopped before the day's end (a delisting) and its close stands still while the spot pair
-- trades on (source note 172).

with mismatches as (

    select contract_symbol, trade_date, spot_symbol, multiplier, spot_perp_log_gap
    from {{ ref('int_um__spot_daily') }}
    where not price_matches and spot_perp_log_gap is not null

),

last_hours as (

    select
        m.contract_symbol,
        m.trade_date,
        arg_max(k.trade_count, k.open_time) as last_trade_count
    from mismatches as m
    inner join {{ ref('int_um__klines_1h') }} as k
        on k.symbol = m.contract_symbol and k.open_time::date = m.trade_date
    group by m.contract_symbol, m.trade_date

)

select m.*
from mismatches as m
left join last_hours as h using (contract_symbol, trade_date)
where coalesce(h.last_trade_count, 1) > 0
