-- One row per candidate rule of the hypothesis engine (signals/candidates.py): its gate 6/7
-- state, the posterior after the closed trades and the history the messages quote, from
-- data/signals/candidates/status.json (rebuilt by the morning run from the chained log and
-- the labels; as_of is its day).

with files as (

    select content::json as doc
    from {{ text_files(var('candidates_status_glob')) }}

),

rules as (

    select
        (doc ->> 'as_of')::date as as_of,
        unnest(cast(doc -> 'rules' as json[])) as r
    from files

)

select
    as_of,
    r ->> 'hash' as rule_hash,
    r ->> 'text' as rule_text,
    r ->> 'side' as side,
    (r ->> 'horizon_days')::integer as horizon_days,
    (r ->> 'registered_on')::date as registered_on,
    -- what is traded: the rule's coins, or BTC / ETH / the top 10 (research/instruments.py)
    coalesce(r ->> 'instrument', 'rule') as instrument,
    r ->> 'state' as state,
    (r ->> 'state_since')::date as state_since,
    (r ->> 'closed_trades')::integer as closed_trades,
    (r ->> 'closed_trade_days')::integer as closed_trade_days,
    (r ->> 'days_running')::integer as days_running,
    (r ->> 'registered_p_edge')::double as registered_p_edge,
    (r ->> 'registered_p_hit')::double as registered_p_hit,
    (r ->> 'post_mean')::double as post_mean_net,
    (r ->> 'post_sd')::double as post_sd_net,
    (r ->> 'post_p_edge')::double as post_p_edge,
    (r ->> 'post_p_hit')::double as post_p_hit,
    -- P(mean net > 0) of the forward record alone (flat prior), gate 6 since 2026-12-04;
    -- null in a status.json written before
    (r ->> 'forward_p_edge')::double as forward_p_edge,
    (r ->> 'history_events')::integer as history_events,
    (r ->> 'history_mean_net')::double as history_mean_net,
    (r ->> 'history_hit_rate')::double as history_hit_rate,
    (r ->> 'history_mean_excess')::double as history_mean_excess
from rules
