-- BTC features per decision day D (docs/btc_track.md): what the 00:07 UTC run of D has.
-- Price features read the spliced daily bars up to D-1 (2015 on); a window needs every one
-- of its days, else NULL. The perpetual's own features (funding, open interest, long/short,
-- taker, turnover, breadth: int_um__features_daily; premium, spot share, book:
-- int_um__structure_features_daily) and DVOL / stablecoins (int_market__regime_daily) start
-- 2020-2021; FRED from 2015 (macros/fred_regime.sql); on-chain (CoinMetrics, day D-2:
-- int_btc__onchain_daily) from 2014. Unit test: days from D on change nothing.

{% set halvings = ['2012-11-28', '2016-07-09', '2020-05-11', '2024-04-20'] %}

with hourly as (

    select
        open_time,
        open_time::date as trade_date,
        close_price,
        ln(close_price / lag(close_price) over (order by open_time)) as log_return,
        open_time - lag(open_time) over (order by open_time) as step
    from {{ ref('int_btc__price_1h') }}

),

-- Realized variance of a day: squared hourly log returns (a return across a gap counts).
day_variance as (

    select trade_date, sum(log_return * log_return) as realized_var
    from hourly
    where log_return is not null and step <= interval 12 hour
    group by trade_date

),

calendar as (

    select d::date as trade_date
    from range(
        (select min(trade_date) from {{ ref('int_btc__bars_1d') }}),
        (select max(trade_date) from {{ ref('int_btc__bars_1d') }}) + 1,
        interval 1 day
    ) as t (d)

),

bars as (

    select c.trade_date, b.close_price, b.high_price, b.low_price, v.realized_var
    from calendar as c
    left join {{ ref('int_btc__bars_1d') }} as b on b.trade_date = c.trade_date
    left join day_variance as v on v.trade_date = c.trade_date

),

price as (

    select
        trade_date + 1 as decision_date,
        trade_date as feature_date,
        close_price,
        {% for k in [1, 3, 7, 14, 30, 90, 180, 365] %}
        close_price / lag(close_price, {{ k }}) over (order by trade_date) - 1 as ret_{{ k }}d,
        {% endfor %}
        {% for k in [20, 50, 200] %}
        close_price / {{ btc_full_window('avg(close_price)', k) }} - 1 as close_to_sma{{ k }},
        {% endfor %}
        {{ btc_full_window('avg(close_price)', 50) }} / {{ btc_full_window('avg(close_price)', 200) }} - 1
            as sma50_to_sma200,
        {% for k in [7, 30, 90] %}
        case when count(realized_var) over (order by trade_date rows between {{ k - 1 }} preceding and current row) = {{ k }}
            then sqrt(avg(realized_var) over (order by trade_date rows between {{ k - 1 }} preceding and current row))
        end as rv_{{ k }}d,
        {% endfor %}
        close_price / {{ btc_full_window('max(high_price)', 365) }} - 1 as drawdown_365d,
        close_price / {{ btc_full_window('min(low_price)', 365) }} - 1 as rise_from_low_365d,
        (close_price - {{ btc_full_window('min(low_price)', 30) }})
            / nullif({{ btc_full_window('max(high_price)', 30) }} - {{ btc_full_window('min(low_price)', 30) }}, 0)
            as range_pos_30d
    from bars

),

-- A day is a feature day once it has closed: its 23:00 candle or a later one exists.
closed as (

    select * from price
    where close_price is not null
        and feature_date < (select (max(open_time) + interval 1 hour)::date from hourly)

),

fred_cutoffs as (

    select decision_date, {{ fred_cutoff('decision_date') }} as fred_date from closed

)

select
    p.decision_date,
    p.feature_date,
    {% for k in [1, 3, 7, 14, 30, 90, 180, 365] %}
    p.ret_{{ k }}d,
    {% endfor %}
    p.close_to_sma20,
    p.close_to_sma50,
    p.close_to_sma200,
    p.sma50_to_sma200,
    p.rv_7d,
    p.rv_30d,
    p.rv_90d,
    p.rv_7d / nullif(p.rv_90d, 0) as rv_7d_to_90d,
    p.drawdown_365d,
    p.rise_from_low_365d,
    p.range_pos_30d,
    p.decision_date - (
        select max(h::date) from (values {% for h in halvings %}(date '{{ h }}'){% if not loop.last %}, {% endif %}{% endfor %}) as t (h)
        where h::date < p.decision_date
    ) as days_since_halving,
    isodow(p.decision_date) as weekday,
    month(p.decision_date) as month_of_year,
    -- The perpetual (2020-02 on).
    u.funding_1d,
    u.funding_7d,
    u.funding_z_30d,
    u.oi_chg_1d,
    u.oi_chg_7d,
    u.oi_to_turnover_7d,
    u.global_ls,
    u.global_ls_chg_7d,
    u.top_position_ls,
    u.top_account_ls,
    u.taker_buy_share_1d,
    u.taker_buy_share_7d,
    u.turnover_z_30d,
    u.breadth_above_sma20,
    u.breadth_ret_7d_median,
    s.premium_1d,
    s.premium_7d,
    s.premium_z_30d,
    s.spot_share_7d,
    s.imbalance_1pct_7d,
    -- Market regime.
    r.dvol_btc,
    r.dvol_btc_chg_7d,
    r.stablecoins_chg_30d,
    f.vix,
    f.vix / nullif(f.vix_7d_before, 0) - 1 as vix_chg_7d,
    f.spx / nullif(f.spx_30d_before, 0) - 1 as spx_ret_30d,
    f.dgs10,
    f.dgs10 - f.dgs10_30d_before as dgs10_chg_30d,
    -- On-chain (CoinMetrics, the values of D-2).
    o.onchain_date,
    o.mvrv,
    o.realized_price_usd,
    o.mvrv_chg_30d,
    o.exch_netflow_7d,
    o.exch_netflow_30d,
    o.exch_supply_share,
    o.exch_supply_chg_30d,
    o.adr_7d_to_365d,
    o.hash_30d_to_60d
from closed as p
left join {{ ref('int_um__features_daily') }} as u
    on u.decision_date = p.decision_date and u.symbol = 'BTCUSDT'
left join {{ ref('int_um__structure_features_daily') }} as s
    on s.decision_date = p.decision_date and s.symbol = 'BTCUSDT'
left join {{ ref('int_market__regime_daily') }} as r on r.decision_date = p.decision_date
left join (
    {{ fred_regime_asof('fred_cutoffs') }}
) as f on f.decision_date = p.decision_date
left join {{ ref('int_btc__onchain_daily') }} as o on o.decision_date = p.decision_date
