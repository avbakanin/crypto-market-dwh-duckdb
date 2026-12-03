-- Market regime per decision day D from public sources (grammar v2 of the hypothesis
-- engine), the same for every member. What the 00:07 UTC run of D has:
-- - DVOL: the candle of D-1 (it closes at 00:00 of D);
-- - stablecoins: the day D-2 (DefiLlama's point of D-1 may still move at 00:07);
-- - FRED: observations dated up to three business days before D (VIX shows up one or two
--   days late, S&P 500 the next morning: source note 148);
-- - BTC realized volatility: int_um__features_daily (days up to D-1).
-- Changes compare with the value 7 (DVOL, VIX) or 30 (stablecoins, S&P 500, 10Y yield)
-- days before the cutoff. FRED values are as of the cutoff (holidays carry the previous
-- observation), never older than 7 days: a stopped source gives NULL, not a stale value.
-- Unit test: rows after each cutoff change nothing.

with days as (

    select distinct universe_date as decision_date
    from {{ ref('int_um__universe_daily') }}

),

cutoffs as (

    select
        decision_date,
        decision_date - 1 as dvol_date,
        decision_date - 2 as stablecoins_date,
        -- dayofweek: Sunday 0 .. Saturday 6; three business days back (Thursday -> Monday)
        decision_date - case dayofweek(decision_date)
            when 0 then 4 when 1 then 5 when 2 then 5 when 3 then 5 else 3
        end as fred_date
    from days

),

dvol as (

    select trade_date, close_dvol
    from {{ ref('stg_market__deribit_dvol_1d') }}
    where currency = 'BTC'

),

stablecoins as (

    select trade_date, stablecoins_usd from {{ ref('stg_market__stablecoins_1d') }}

),

fred_points as (

    select
        c.decision_date,
        s.series_id,
        o.days_back,
        c.fred_date - o.days_back as at_date
    from cutoffs as c
    cross join (values ('VIXCLS'), ('DGS10'), ('SP500')) as s (series_id)
    cross join (values (0), (7), (30)) as o (days_back)

),

fred_asof as (

    select
        p.decision_date,
        p.series_id,
        p.days_back,
        case when f.observation_date >= p.at_date - 7 then f.value end as value
    from fred_points as p
    asof left join {{ ref('stg_market__fred_daily') }} as f
        on f.series_id = p.series_id and p.at_date >= f.observation_date

),

fred as (

    select
        decision_date,
        max(value) filter (where series_id = 'VIXCLS' and days_back = 0) as vix,
        max(value) filter (where series_id = 'VIXCLS' and days_back = 7) as vix_7d_before,
        max(value) filter (where series_id = 'SP500' and days_back = 0) as spx,
        max(value) filter (where series_id = 'SP500' and days_back = 30) as spx_30d_before,
        max(value) filter (where series_id = 'DGS10' and days_back = 0) as dgs10,
        max(value) filter (where series_id = 'DGS10' and days_back = 30) as dgs10_30d_before
    from fred_asof
    group by decision_date

),

btc as (

    select decision_date, rv_30d as btc_rv_30d
    from {{ ref('int_um__features_daily') }}
    where symbol = 'BTCUSDT'

)

select
    c.decision_date,
    d0.close_dvol as dvol_btc,
    d0.close_dvol / nullif(d7.close_dvol, 0) - 1 as dvol_btc_chg_7d,
    s0.stablecoins_usd,
    s0.stablecoins_usd / nullif(s30.stablecoins_usd, 0) - 1 as stablecoins_chg_30d,
    f.vix,
    f.vix / nullif(f.vix_7d_before, 0) - 1 as vix_chg_7d,
    f.spx / nullif(f.spx_30d_before, 0) - 1 as spx_ret_30d,
    f.dgs10,
    f.dgs10 - f.dgs10_30d_before as dgs10_chg_30d,
    b.btc_rv_30d
from cutoffs as c
left join dvol as d0 on d0.trade_date = c.dvol_date
left join dvol as d7 on d7.trade_date = c.dvol_date - 7
left join stablecoins as s0 on s0.trade_date = c.stablecoins_date
left join stablecoins as s30 on s30.trade_date = c.stablecoins_date - 30
left join fred as f on f.decision_date = c.decision_date
left join btc as b on b.decision_date = c.decision_date
