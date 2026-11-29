-- One row per run of the hypothesis engine (research/engine.py): the funnel of the rules
-- through gates 1-5, from data/research/engine/<run_id>/manifest.json.

with files as (

    select content::json as doc
    from {{ text_files(var('engine_manifests_glob')) }}

)

select
    doc ->> 'run_id' as run_id,
    strptime(doc ->> 'run_id', '%Y%m%dT%H%M%SZ') as run_at,
    (doc ->> 'week')::date as week,
    (doc ->> 'grammar_version')::integer as grammar_version,
    (doc -> 'funnel' ->> 'grammar_rules')::integer as grammar_rules,
    (doc -> 'funnel' ->> 'evaluated_now')::integer as evaluated_now,
    (doc -> 'funnel' ->> 'records')::integer as records,
    (doc -> 'funnel' ->> 'gate1')::integer as gate1,
    (doc -> 'funnel' ->> 'gate2')::integer as gate2,
    (doc -> 'funnel' ->> 'bh_family')::integer as bh_family,
    (doc -> 'funnel' ->> 'gate3')::integer as gate3,
    (doc -> 'funnel' ->> 'gate4')::integer as gate4,
    (doc -> 'funnel' ->> 'gate5')::integer as gate5
from files
