-- Candidate rules of the hypothesis engine with their paper record so far: state (gates
-- 6-7), closed trades and their realized mean and hit rate next to the posterior and the
-- history (signals/candidates.py).

with rules as (

    select * from {{ ref('stg_signals__candidate_rules') }}

),

closed as (

    select
        rule_hash,
        count(*) as entries_logged,
        count(*) filter (where is_closed) as closed_entries,
        avg(net_return) filter (where is_closed) as realized_mean_net,
        avg((net_return > 0)::integer) filter (where is_closed) as realized_hit_rate,
        quantile_cont(mae, 0.1) filter (where is_closed) as realized_mae_p10
    from {{ ref('stg_signals__candidate_entries') }}
    group by rule_hash

)

select
    rules.*,
    coalesce(closed.entries_logged, 0) as entries_logged,
    closed.realized_mean_net,
    closed.realized_hit_rate,
    closed.realized_mae_p10
from rules
left join closed using (rule_hash)
