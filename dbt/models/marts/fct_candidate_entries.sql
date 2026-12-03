-- Every logged entry of a candidate rule with its outcome once closed (signals/candidates.py):
-- what the dashboard lists next to the rule's text.

select
    entries.decision_date,
    entries.rule_hash,
    rules.rule_text,
    entries.symbol,
    entries.side,
    entries.horizon_days,
    entries.p_edge,
    entries.p_hit,
    entries.expected_net,
    entries.is_closed,
    entries.net_return,
    case when entries.is_closed then entries.net_return > 0 end as is_hit,
    entries.mae,
    entries.mfe
from {{ ref('stg_signals__candidate_entries') }} as entries
left join {{ ref('stg_signals__candidate_rules') }} as rules using (rule_hash)
