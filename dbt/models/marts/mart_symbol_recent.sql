-- The last 120 decision days of the members, one row per (decision_date D, member of D):
-- what the morning run of D saw about a coin (features from days up to D-1, premium D-1,
-- book depth D-2) with the close of D-1. Read by the MCP server's `symbol` tool
-- (mcp_server/, docs/mcp.md) from the Parquet export; the window keeps the file small
-- (~12 000 rows) while covering the longest feature window that matters for a chart.

{% set window_days = 120 %}

with features as (

    select * from {{ ref('int_um__features_daily') }}

),

last_day as (

    select max(decision_date) as decision_date from features

)

select
    f.decision_date,
    f.feature_date,
    f.symbol,
    f.turnover_rank,
    b.close_price,
    f.ret_1d,
    f.ret_7d,
    f.ret_30d,
    f.close_to_sma20,
    f.close_to_sma50,
    f.rv_30d,
    f.atr_14d_pct,
    f.avg_turnover_30d,
    f.turnover_z_30d,
    f.taker_buy_share_7d,
    f.funding_1d,
    f.funding_7d,
    f.funding_z_30d,
    f.oi_usdt,
    f.oi_chg_1d,
    f.oi_chg_7d,
    f.global_ls,
    f.top_position_ls,
    f.rel_btc_ret_7d,
    f.beta_btc_30d,
    s.premium_1d,
    s.premium_z_30d,
    s.depth_1pct_usdt,
    s.depth_chg_7d
from features as f
cross join last_day
left join {{ ref('int_um__structure_features_daily') }} as s
    on f.decision_date = s.decision_date and f.symbol = s.symbol
left join {{ ref('int_um__daily_bars') }} as b
    on f.symbol = b.symbol and f.feature_date = b.trade_date
where f.decision_date > last_day.decision_date - {{ window_days }}
