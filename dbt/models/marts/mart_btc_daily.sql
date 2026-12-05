-- One row per BTC decision day for the dashboard's BTC tab (docs/btc_track.md): the bar of
-- the feature day (D-1), the day's features and what a position opened at D 01:00 earned
-- over 1, 3, 7 and 14 days (NULL until labelled), long and short, with its MAE.

{% set horizons = {1: 24, 3: 72, 7: 168, 14: 336} %}

with labels as (

    select
        decision_date,
        max(era) as era
        {% for days, hours in horizons.items() %},
        max(net_return_long) filter (where horizon_hours = {{ hours }}) as net_long_{{ days }}d,
        max(net_return_short) filter (where horizon_hours = {{ hours }}) as net_short_{{ days }}d,
        max(mae_long) filter (where horizon_hours = {{ hours }}) as mae_long_{{ days }}d,
        max(mae_short) filter (where horizon_hours = {{ hours }}) as mae_short_{{ days }}d
        {% endfor %}
    from {{ ref('fct_btc_forward_returns') }}
    where cadence = '1d'
    group by decision_date

)

select
    f.*,
    b.open_price,
    b.high_price,
    b.low_price,
    b.close_price,
    b.price_source,
    l.* exclude (decision_date)
from {{ ref('int_btc__features_daily') }} as f
inner join {{ ref('int_btc__bars_1d') }} as b on b.trade_date = f.feature_date
left join labels as l on l.decision_date = f.decision_date
