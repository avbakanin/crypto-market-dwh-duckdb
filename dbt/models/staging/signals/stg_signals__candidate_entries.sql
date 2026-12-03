-- One row per logged entry of a candidate rule (signals/candidates.py): the probabilities
-- quoted on its day (what the calibration checks) and, once the labels cover its horizon,
-- its net after the engine's event costs, MAE and MFE (data/signals/candidates/status.json).

with files as (

    select content::json as doc
    from {{ text_files(var('candidates_status_glob')) }}

),

entries as (

    select
        (doc ->> 'as_of')::date as as_of,
        unnest(cast(doc -> 'entries' as json[])) as e
    from files

)

select
    as_of,
    (e ->> 'decision_date')::date as decision_date,
    e ->> 'hash' as rule_hash,
    e ->> 'symbol' as symbol,
    e ->> 'side' as side,
    (e ->> 'horizon_days')::integer as horizon_days,
    (e ->> 'p_edge')::double as p_edge,
    (e ->> 'p_hit')::double as p_hit,
    (e ->> 'expected_net')::double as expected_net,
    (e ->> 'closed')::boolean as is_closed,
    (e ->> 'net')::double as net_return,
    (e ->> 'mae')::double as mae,
    (e ->> 'mfe')::double as mfe
from entries
