{{ config(severity='warn', store_failures_as='table', alias='dq_market_events_per_year') }}

-- Events per complete year: 8 scheduled FOMC decisions (2020 had 2 emergency ones), 12
-- CPI and NFP releases (the 2025 shutdown merged two months into one release of each),
-- 12 expiries. Outside the bounds: a schedule or a seed went wrong.

with counts as (

    select event_type, year(event_date) as event_year, count(*) as events
    from {{ ref('fct_market_events') }}
    where year(event_date) < year(current_date)
    group by all

)

select *
from counts
where events not between
    case event_type when 'FOMC' then 8 when 'OPEX' then 12 else 11 end
    and case event_type when 'FOMC' then 10 when 'OPEX' then 12 else 13 end
