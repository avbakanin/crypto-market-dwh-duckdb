-- The hypothesis engine's funnel, one row per step (docs/hypothesis_engine.md): the
-- latest run's rules per gate (filter: same data; evidence: new information), then the
-- candidates in their paper record by state (signals/candidates.py).

with latest as (

    select * from {{ ref('stg_signals__engine_runs') }}
    order by run_at desc
    limit 1

),

gates as (

    select 1 as step, 'grammar' as stage, '-' as kind, grammar_rules as rules from latest
    union all select 2, 'gate 1 discovery', 'filter', gate1 from latest
    union all select 3, 'gate 2 robustness', 'filter', gate2 from latest
    union all select 4, 'gate 3 validation (BH)', 'evidence', gate3 from latest
    union all select 5, 'gate 4 matched placebo', 'evidence', gate4 from latest
    union all select 6, 'gate 5 one per bet', 'filter', gate5 from latest

),

candidates as (

    select * from {{ ref('stg_signals__candidate_rules') }}

),

paper as (

    select 7 as step, 'registered (paper)' as stage, 'evidence' as kind, count(*) as rules
    from candidates
    union all
    select 8, 'gate 6 ready (awaits the owner)', 'evidence',
        count(*) filter (where state in ('ready', 'signal', 'demoted'))
    from candidates
    union all
    select 9, 'signal', 'evidence', count(*) filter (where state = 'signal') from candidates
    union all
    select 10, 'killed or demoted', 'evidence',
        count(*) filter (where state in ('killed', 'demoted'))
    from candidates

)

select
    step,
    stage,
    kind,
    rules,
    (select run_id from latest) as engine_run_id
from (select * from gates union all select * from paper)
