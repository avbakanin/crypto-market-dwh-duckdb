{#
    FRED values a run of decision day D has (int_market__regime_daily, int_btc__features_daily):
    observations dated up to three business days before D (VIX shows up one or two days
    late, S&P 500 the next morning: source note 148), as of that cutoff (holidays carry the
    previous observation) and never older than 7 days, plus the values 7 and 30 days
    before the cutoff for the changes.
#}

{# The FRED cutoff of a decision date: three business days back (Thursday -> Monday). #}
{% macro fred_cutoff(decision_date) -%}
    {{ decision_date }} - case dayofweek({{ decision_date }})
        when 0 then 4 when 1 then 5 when 2 then 5 when 3 then 5 else 3
    end
{%- endmacro %}


{# One row per decision_date of `cutoffs` (columns decision_date, fred_date): vix,
   vix_7d_before, spx, spx_30d_before, dgs10, dgs10_30d_before. #}
{% macro fred_regime_asof(cutoffs) %}
    select
        p.decision_date,
        max(p.value) filter (where p.series_id = 'VIXCLS' and p.days_back = 0) as vix,
        max(p.value) filter (where p.series_id = 'VIXCLS' and p.days_back = 7) as vix_7d_before,
        max(p.value) filter (where p.series_id = 'SP500' and p.days_back = 0) as spx,
        max(p.value) filter (where p.series_id = 'SP500' and p.days_back = 30) as spx_30d_before,
        max(p.value) filter (where p.series_id = 'DGS10' and p.days_back = 0) as dgs10,
        max(p.value) filter (where p.series_id = 'DGS10' and p.days_back = 30)
            as dgs10_30d_before
    from (
        select
            points.decision_date,
            points.series_id,
            points.days_back,
            case when f.observation_date >= points.at_date - 7 then f.value end as value
        from (
            select c.decision_date, s.series_id, o.days_back, c.fred_date - o.days_back as at_date
            from {{ cutoffs }} as c
            cross join (values ('VIXCLS'), ('DGS10'), ('SP500')) as s (series_id)
            cross join (values (0), (7), (30)) as o (days_back)
        ) as points
        asof left join {{ ref('stg_market__fred_daily') }} as f
            on f.series_id = points.series_id and points.at_date >= f.observation_date
    ) as p
    group by p.decision_date
{% endmacro %}
