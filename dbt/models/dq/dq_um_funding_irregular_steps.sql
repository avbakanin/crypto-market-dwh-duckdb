-- Archive funding settlements whose next one is neither interval_hours later nor the next
-- one's interval later, one row per such step, classified:
--   interval_change    the interval changes and the step is shorter than the longer of
--                      the two intervals: Binance moves the contract onto the new grid
--                      (1 h -> 4 h after 2 or 3 h, 8 h -> 2 h after 4 or 6 h). Expected.
--   missed_settlement  any longer step: a settlement or a month of data is missing.
-- Only missed settlements are a DQ warning (assert_um_funding_follows_interval).

with settlements as (

    select
        contract_symbol,
        funding_hour,
        interval_hours,
        lead(funding_hour) over (
            partition by contract_symbol order by funding_hour
        ) as next_funding_hour,
        lead(interval_hours) over (
            partition by contract_symbol order by funding_hour
        ) as next_interval_hours
    from {{ ref('stg_binance__um_archive_funding_rate') }}

),

irregular as (

    select
        *,
        datediff('minute', funding_hour, next_funding_hour) / 60.0 as step_hours
    from settlements
    where next_funding_hour is not null
        and next_funding_hour - funding_hour
            not in (to_hours(interval_hours), to_hours(next_interval_hours))

)

select
    contract_symbol,
    funding_hour,
    next_funding_hour,
    interval_hours,
    next_interval_hours,
    step_hours,
    case
        when interval_hours <> next_interval_hours
            and step_hours < greatest(interval_hours, next_interval_hours)
            then 'interval_change'
        else 'missed_settlement'
    end as step_kind
from irregular
