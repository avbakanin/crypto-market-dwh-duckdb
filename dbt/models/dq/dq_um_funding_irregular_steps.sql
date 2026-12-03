-- Archive funding settlements whose next one is neither interval_hours later nor the next
-- one's interval later, one row per such step, classified (first match wins):
--   interval_change    the interval changes and the step is shorter than the longer of
--                      the two intervals: Binance moves the contract onto the new grid
--                      (1 h -> 4 h after 2 or 3 h, 8 h -> 2 h after 4 or 6 h). Expected.
--   exchange_skip      Binance did not settle the hour for the whole exchange (2026-06-24
--                      04:00 UTC, 1 h contracts 01-04). Each settlement hour the step skips
--                      on the contract's grid is judged against its peers: the contracts
--                      whose grid has that hour (a step of at most a day covers it, so a
--                      contract in a listing gap does not count). An hour is skipped by the
--                      exchange with at least skip_min_peers peers of which at most
--                      skip_max_present_share settled it, unknown with fewer peers, and
--                      settled otherwise. The step is an exchange skip if one hour is
--                      skipped by the exchange and none settled: 1 h contracts are too few
--                      to judge 01-03, the 4 h ones confirm 04. Expected.
--   listing_gap        no daily bar with a trade on any whole day inside the step: the
--                      contract was not trading (delisted and relisted; the archive keeps
--                      flat bars with no trades there). Expected.
--   missed_settlement  anything else: a settlement or a month of data is missing.
-- Only missed settlements are a DQ warning (assert_um_funding_follows_interval).
--
-- skip_max_present_share = 0.5: an exchange-wide skip is a majority by definition; the
-- known one leaves ~4 % of the peers settled (16 of ~410 4-hour contracts), a contract's
-- own miss leaves nearly all of them settled, and 0.5 is far from both. skip_min_peers = 5:
-- a share of fewer contracts says nothing about the exchange.
{% set skip_max_present_share = 0.5 %}
{% set skip_min_peers = 5 %}
{% set skip_max_step_hours = 24 %}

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

steps as (

    select
        *,
        datediff('minute', funding_hour, next_funding_hour) / 60.0 as step_hours
    from settlements
    where next_funding_hour is not null

),

irregular as (

    select
        *,
        interval_hours <> next_interval_hours
            and step_hours < greatest(interval_hours, next_interval_hours)
            as is_interval_change
    from steps
    where next_funding_hour - funding_hour
        not in (to_hours(interval_hours), to_hours(next_interval_hours))

),

-- The settlement hours a short step skips on the contract's own grid.
missing_hours as (

    select
        i.contract_symbol,
        i.funding_hour,
        i.interval_hours,
        unnest(generate_series(
            i.funding_hour + to_hours(i.interval_hours),
            i.next_funding_hour - interval 1 minute,
            to_hours(i.interval_hours)
        )) as missing_hour
    from irregular as i
    where not i.is_interval_change
        and i.step_hours <= {{ skip_max_step_hours }}

),

-- The peers of each missing hour: contracts whose step of at most a day covers the hour
-- and whose grid has it.
hour_peers as (

    select
        h.missing_hour,
        count(*) as peers,
        count(*) filter (where s.funding_hour = h.missing_hour) as peers_settled
    from (select distinct missing_hour from missing_hours) as h
    inner join steps as s
        on s.funding_hour <= h.missing_hour
        and s.next_funding_hour > h.missing_hour
        and s.step_hours <= {{ skip_max_step_hours }}
    where datediff('hour', s.funding_hour, h.missing_hour) % s.interval_hours = 0
    group by all

),

hour_status as (

    select
        missing_hour,
        case
            when peers < {{ skip_min_peers }} then 'unknown'
            when peers_settled <= {{ skip_max_present_share }} * peers then 'skipped'
            else 'settled'
        end as hour_status
    from hour_peers

),

exchange_skips as (

    select m.contract_symbol, m.funding_hour
    from missing_hours as m
    left join hour_status as h using (missing_hour)
    group by all
    having bool_and(coalesce(h.hour_status, 'unknown') <> 'settled')
        and bool_or(h.hour_status = 'skipped')

),

listing_gaps as (

    select i.contract_symbol, i.funding_hour
    from irregular as i
    where not i.is_interval_change
        and i.next_funding_hour::date - i.funding_hour::date >= 2
        and not exists (
            select 1
            from {{ ref('int_um__daily_bars') }} as b
            where b.symbol = i.contract_symbol
                and b.trade_count > 0
                and b.trade_date > i.funding_hour::date
                and b.trade_date < i.next_funding_hour::date
        )

)

select
    i.contract_symbol,
    i.funding_hour,
    i.next_funding_hour,
    i.interval_hours,
    i.next_interval_hours,
    i.step_hours,
    case
        when i.is_interval_change then 'interval_change'
        when x.contract_symbol is not null then 'exchange_skip'
        when g.contract_symbol is not null then 'listing_gap'
        else 'missed_settlement'
    end as step_kind
from irregular as i
left join exchange_skips as x using (contract_symbol, funding_hour)
left join listing_gaps as g using (contract_symbol, funding_hour)
