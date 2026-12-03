-- Drift of the decision days (signals/monitor.py): per subject, feature and reference, the
-- share of the days' values outside the reference's p1-p99, PSI and KS, from
-- data/signals/monitor/status.json. is_alert: the monitor's thresholds met.

with files as (

    select content::json as doc
    from {{ text_files(var('monitor_status_glob')) }}

),

rows as (

    select
        (doc ->> 'as_of')::date as as_of,
        unnest(cast(doc -> 'drift' as json[])) as d
    from files

)

select
    as_of,
    d ->> 'stream' as stream,
    d ->> 'subject' as subject,
    d ->> 'subject_text' as subject_text,
    d ->> 'feature' as feature,
    d ->> 'reference' as reference,
    (d ->> 'live_days')::integer as live_days,
    (d ->> 'reference_days')::integer as reference_days,
    (d ->> 'out_share')::double as out_share,
    (d ->> 'psi')::double as psi,
    (d ->> 'ks')::double as ks,
    (d ->> 'is_alert')::boolean as is_alert
from rows
