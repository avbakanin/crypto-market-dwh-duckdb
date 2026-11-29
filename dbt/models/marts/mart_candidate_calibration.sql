-- Calibration of the hit probability the messages quote (docs/hypothesis_engine.md): closed
-- entries binned by the p_hit logged on their day, against the share that ended with a net
-- gain. Interval: Wilson 95 %. A bin whose predicted mean falls outside its interval is off
-- (flag); with few entries per bin the interval is wide and nothing is flagged.

with closed as (

    select
        least(floor(p_hit * 10), 9) / 10 as p_hit_bin,
        p_hit,
        (net_return > 0)::integer as hit
    from {{ ref('stg_signals__candidate_entries') }}
    where is_closed

),

bins as (

    select
        p_hit_bin,
        count(*) as closed_entries,
        avg(p_hit) as predicted_hit_rate,
        avg(hit) as realized_hit_rate
    from closed
    group by p_hit_bin

),

wilson as (

    select
        *,
        (realized_hit_rate + 1.96 ^ 2 / (2 * closed_entries)
            - 1.96 * sqrt(realized_hit_rate * (1 - realized_hit_rate) / closed_entries
                + 1.96 ^ 2 / (4 * closed_entries ^ 2)))
        / (1 + 1.96 ^ 2 / closed_entries) as ci_low,
        (realized_hit_rate + 1.96 ^ 2 / (2 * closed_entries)
            + 1.96 * sqrt(realized_hit_rate * (1 - realized_hit_rate) / closed_entries
                + 1.96 ^ 2 / (4 * closed_entries ^ 2)))
        / (1 + 1.96 ^ 2 / closed_entries) as ci_high
    from bins

)

select
    *,
    predicted_hit_rate not between ci_low and ci_high as is_off
from wilson
