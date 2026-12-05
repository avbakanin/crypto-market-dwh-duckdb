-- Inputs of BTC's volatility forecast (docs/btc_track.md, "Volatility and leverage") per
-- decision time T (00, 03, .., 21 UTC, as int_btc__features_3h), from the candles opened
-- before T (to T-1h: the candle that closed at T), on a dense hourly grid:
-- - rv_24h / rv_168h / rv_720h: the mean squared hourly log return over the last 24 / 168 /
--   720 hours (HAR's inputs);
-- - ewma_r2: s_t = lambda s_t-1 + (1 - lambda) r2_t from s = 0 before the first candle, with
--   the one EWMA lambda of seed btc_vol_model (NULL when no horizon uses EWMA), computed in
--   closed form, lambda^t * sum(lambda^-k r2_k).
-- A missing hour counts as zero and a return across a gap of more than 12 hours is left out
-- (as the daily features and research/btc_vol.py). From 720 hours of history. Unit test:
-- candles from T on change nothing.

with prices as (

    select
        open_time,
        ln(close_price / lag(close_price) over (order by open_time)) as log_return,
        open_time - lag(open_time) over (order by open_time) as step
    from {{ ref('int_btc__price_1h') }}

),

grid as (

    select
        t as open_time,
        row_number() over (order by t) - 1 as k
    from range(
        (select min(open_time) from prices),
        (select max(open_time) from prices) + interval 1 hour,
        interval 1 hour
    ) as g (t)

),

squared as (

    select
        g.open_time,
        g.k,
        coalesce(case when p.step <= interval 12 hour then p.log_return * p.log_return end, 0)
            as r2
    from grid as g
    left join prices as p on p.open_time = g.open_time

),

ewma_lambda as (

    select max(ewma_lambda) as lam from {{ ref('btc_vol_model') }} where model = 'ewma'

),

windows as (

    select
        s.open_time + interval 1 hour as decision_time,
        s.k,
        {% for n in [24, 168, 720] %}
        avg(s.r2) over (order by s.k rows between {{ n - 1 }} preceding and current row) as rv_{{ n }}h,
        {% endfor %}
        (1 - l.lam) * exp(s.k * ln(l.lam))
            * sum(exp(-s.k * ln(l.lam)) * s.r2) over (order by s.k rows between unbounded preceding and current row)
            as ewma_r2
    from squared as s
    cross join ewma_lambda as l

)

select decision_time, rv_24h, rv_168h, rv_720h, ewma_r2
from windows
where hour(decision_time) % 3 = 0
    and k >= 719
    -- Every window has a trade: log of zero variance is undefined.
    and rv_24h > 0
