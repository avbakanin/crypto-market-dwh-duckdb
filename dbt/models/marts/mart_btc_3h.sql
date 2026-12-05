-- One row per BTC intraday decision (every third hour) for the dashboard's BTC tab
-- (docs/btc_track.md): the close of the feature hour (T-1h), the features and what a
-- position opened at T+1h earned over 4, 12 and 24 hours (NULL until labelled).

{% set horizons = [4, 12, 24] %}

with labels as (

    select
        decision_time,
        max(era) as era
        {% for h in horizons %},
        max(net_return_long) filter (where horizon_hours = {{ h }}) as net_long_{{ h }}h,
        max(net_return_short) filter (where horizon_hours = {{ h }}) as net_short_{{ h }}h,
        max(mae_long) filter (where horizon_hours = {{ h }}) as mae_long_{{ h }}h,
        max(mae_short) filter (where horizon_hours = {{ h }}) as mae_short_{{ h }}h
        {% endfor %}
    from {{ ref('fct_btc_forward_returns') }}
    where cadence = '3h'
    group by decision_time

)

select
    f.*,
    p.close_price,
    l.* exclude (decision_time)
from {{ ref('int_btc__features_3h') }} as f
inner join {{ ref('int_btc__price_1h') }} as p on p.open_time = f.feature_hour
left join labels as l on l.decision_time = f.decision_time
