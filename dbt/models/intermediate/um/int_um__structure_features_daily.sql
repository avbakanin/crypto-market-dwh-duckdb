-- Market-structure features per (decision_date D, member of D), a sibling of
-- int_um__features_daily (whose columns the frozen forward-test models read). What each
-- source has at the 00:07 run of D:
-- - premium: the API tail holds the hours of D-1, so premium features read up to D-1;
-- - spot and book depth: archive only, D-1 is published in the morning of D, so they read
--   up to D-2 (source note 143).
-- A day counts only when it is whole enough (premium and depth: >= 20 hours; spot: the
-- pair's price matches the contract's); a window that lacks valid days gives NULL, never a
-- neighbour's value. Unit test: rows of D-1 (spot, depth) and of D (premium) change nothing.

with premium as (

    select
        symbol,
        trade_date,
        premium_mean as premium_1d,
        case when {{ um_trailing('count(*)', 7) }} = 7
            then {{ um_trailing('avg(premium_mean)', 7) }} end as premium_7d,
        case when {{ um_trailing('count(*)', 30) }} = 30
            then (premium_mean - {{ um_trailing('avg(premium_mean)', 30) }})
                / nullif({{ um_trailing('stddev_samp(premium_mean)', 30) }}, 0) end
            as premium_z_30d
    from {{ ref('int_um__premium_daily') }}
    where hours_present >= 20

),

spot_days as (

    select
        s.contract_symbol as symbol,
        s.trade_date,
        s.spot_quote_volume::double as spot_qv,
        s.spot_taker_buy_quote_volume::double as spot_taker_qv,
        b.quote_volume::double as perp_qv
    from {{ ref('int_um__spot_daily') }} as s
    inner join {{ ref('int_um__daily_bars') }} as b
        on b.symbol = s.contract_symbol and b.trade_date = s.trade_date
    where s.price_matches

),

spot as (

    select
        symbol,
        trade_date,
        case when {{ um_trailing('count(*)', 7) }} = 7
            then {{ um_trailing('sum(spot_qv)', 7) }}
                / nullif({{ um_trailing('sum(spot_qv + perp_qv)', 7) }}, 0) end
            as spot_share_7d,
        case when {{ um_trailing('count(*)', 30) }} = 30
            then {{ um_trailing('sum(spot_qv)', 30) }}
                / nullif({{ um_trailing('sum(spot_qv + perp_qv)', 30) }}, 0) end
            as spot_share_30d,
        case when {{ um_trailing('count(*)', 7) }} = 7
            then {{ um_trailing('sum(spot_taker_qv)', 7) }}
                / nullif({{ um_trailing('sum(spot_qv)', 7) }}, 0) end
            as spot_taker_buy_share_7d
    from spot_days

),

depth_days as (

    select
        d.contract_symbol as symbol,
        d.trade_date,
        d.bid_depth_1pct_usdt + d.ask_depth_1pct_usdt as depth_1pct_usdt,
        d.imbalance_1pct,
        b.quote_volume::double as perp_qv
    from {{ ref('int_um__book_depth_daily') }} as d
    left join {{ ref('int_um__daily_bars') }} as b
        on b.symbol = d.contract_symbol and b.trade_date = d.trade_date
    where d.hours_present >= 20

),

depth as (

    select
        symbol,
        trade_date,
        depth_1pct_usdt,
        case when {{ um_trailing('count(perp_qv)', 7) }} = 7
            then depth_1pct_usdt / nullif({{ um_trailing('avg(perp_qv)', 7) }}, 0) end
            as depth_1pct_to_turnover_7d,
        depth_1pct_usdt / nullif({{ um_days_ago('depth_1pct_usdt', 7) }}, 0) - 1
            as depth_chg_7d,
        case when {{ um_trailing('count(imbalance_1pct)', 7) }} = 7
            then {{ um_trailing('avg(imbalance_1pct)', 7) }} end as imbalance_1pct_7d
    from depth_days

),

members as (

    select universe_date as decision_date, symbol, turnover_rank
    from {{ ref('int_um__universe_daily') }}
    where is_member

)

select
    m.decision_date,
    m.symbol,
    m.turnover_rank,
    p.premium_1d,
    p.premium_7d,
    p.premium_z_30d,
    s.spot_share_7d,
    s.spot_share_7d - s.spot_share_30d as spot_share_chg_30d,
    s.spot_taker_buy_share_7d,
    d.depth_1pct_usdt,
    d.depth_1pct_to_turnover_7d,
    d.depth_chg_7d,
    d.imbalance_1pct_7d
from members as m
left join premium as p on p.symbol = m.symbol and p.trade_date = m.decision_date - 1
left join spot as s on s.symbol = m.symbol and s.trade_date = m.decision_date - 2
left join depth as d on d.symbol = m.symbol and d.trade_date = m.decision_date - 2
