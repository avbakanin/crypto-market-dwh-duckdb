-- BTC's expected volatility and the leverage a position survives, per decision time T (every
-- 3 hours) and horizon (4 / 12 / 24 / 72 / 168 / 336 hours from the entry at T+1h), docs/
-- btc_track.md "Volatility and leverage". CONTEXT, not a signal.
-- - sigma: the forecast standard deviation of the trade's log return (seed btc_vol_model:
--   HAR in logs on int_btc__rv_3h, or EWMA), its variance made non-decreasing in the horizon
--   (a longer trade's hours include a shorter one's; as research/btc_vol.py);
-- - sigma_event: with the FOMC and CPI releases inside the trade's hours added: each adds
--   (ratio^2 - 1) x its window of normal hourly variance, the ratio being BTC's mean
--   absolute return after such releases against ordinary days (mart_market_event_summary,
--   all events): the 4-hour one for a horizon under 24 hours, else the larger of the 4- and
--   24-hour ones; non-decreasing in the horizon as sigma;
-- - mae_<side>_p<p>: the adverse move p of trades stayed above (seed btc_mae_quantiles, z
--   sigmas of the forecast, checked out of sample), deepening with the horizon, and
--   lev_<side>_p<p> = 1 / (|mae| + the 1 % maintenance margin): the leverage that move does
--   not liquidate, so never higher for a longer hold.

{% set probabilities = [(90, 0.9), (95, 0.95), (99, 0.99)] %}

with models as (

    select * from {{ ref('btc_vol_model') }}

),

model_forecasts as (

    select
        r.decision_time,
        m.horizon_hours,
        m.model,
        case m.model
            when 'ewma' then m.horizon_hours * r.ewma_r2
            else m.horizon_hours * exp(
                m.a + m.b_day * ln(r.rv_24h) + m.b_week * ln(r.rv_168h)
                + m.b_month * ln(r.rv_720h) + m.resid_var / 2
            )
        end as variance
    from {{ ref('int_btc__rv_3h') }} as r
    cross join models as m

),

forecasts as (

    select
        decision_time,
        horizon_hours,
        model,
        max(variance) over (
            partition by decision_time order by horizon_hours
            rows between unbounded preceding and current row
        ) as variance
    from model_forecasts

),

ratios as (

    select
        event_type,
        greatest(ratio_abs_ret_4h * ratio_abs_ret_4h - 1, 0) * 4 as extra_hours_4h,
        greatest(ratio_abs_ret_24h * ratio_abs_ret_24h - 1, 0) * 24 as extra_hours_24h
    from {{ ref('mart_market_event_summary') }}
    where symbol = 'BTCUSDT' and grouping = 'all' and event_type in ('FOMC', 'CPI')

),

events as (

    select
        f.decision_time,
        f.horizon_hours,
        sum(
            case when f.horizon_hours < 24 then r.extra_hours_4h
                else greatest(r.extra_hours_4h, r.extra_hours_24h) end
        ) as extra_hours,
        string_agg(
            e.event_type || ' ' || strftime(e.event_time_utc, '%m-%d %H:%M'), ', '
            order by e.event_time_utc
        ) as events_in_window
    from forecasts as f
    -- [entry, exit): the reaction follows the release, so one at the entry hour is inside the
    -- hold and one at the exit hour is not.
    inner join {{ ref('fct_market_events') }} as e
        on e.event_time_utc >= f.decision_time + interval 1 hour
        and e.event_time_utc < f.decision_time + interval 1 hour + to_hours(f.horizon_hours)
    inner join ratios as r on r.event_type = e.event_type
    group by all

),

with_events as (

    select
        f.decision_time,
        f.horizon_hours,
        f.model,
        f.variance,
        f.variance * (1 + coalesce(e.extra_hours, 0) / f.horizon_hours) as variance_event,
        e.events_in_window
    from forecasts as f
    left join events as e
        on e.decision_time = f.decision_time and e.horizon_hours = f.horizon_hours

),

risk as (

    -- The event-raised variance is non-decreasing in the horizon too.
    select
        decision_time,
        horizon_hours,
        model,
        sqrt(variance) as sigma,
        sqrt(max(variance_event) over (
            partition by decision_time order by horizon_hours
            rows between unbounded preceding and current row
        )) as sigma_event,
        events_in_window
    from with_events

),

by_horizon as (

    select
        r.*,
        {% for side in ['long', 'short'] %}
        {% for pct, p in probabilities %}
        max(q.z * r.sigma_event) filter (where q.side = '{{ side }}' and q.p = {{ p }})
            as mae_{{ side }}_p{{ pct }}{{ ',' if not loop.last or side == 'long' }}
        {% endfor %}
        {% endfor %}
    from risk as r
    inner join {{ ref('btc_mae_quantiles') }} as q on q.horizon_hours = r.horizon_hours
    group by all

)

-- A longer trade's adverse move includes a shorter one's: the move only deepens with the
-- horizon (a quantile of fewer 3- to 14-day trades may come out shallower).
select
    decision_time,
    horizon_hours,
    model,
    sigma,
    sigma_event,
    events_in_window,
    {% for side in ['long', 'short'] %}
    {% for pct, p in probabilities %}
    min(mae_{{ side }}_p{{ pct }}) over (
        partition by decision_time order by horizon_hours
        rows between unbounded preceding and current row
    ) as mae_{{ side }}_p{{ pct }},
    {% endfor %}
    {% endfor %}
    {% for side in ['long', 'short'] %}
    {% for pct, p in probabilities %}
    1 / (abs(min(mae_{{ side }}_p{{ pct }}) over (
        partition by decision_time order by horizon_hours
        rows between unbounded preceding and current row
    )) + 0.01) as lev_{{ side }}_p{{ pct }}{{ ',' if not loop.last or side == 'long' }}
    {% endfor %}
    {% endfor %}
from by_horizon
