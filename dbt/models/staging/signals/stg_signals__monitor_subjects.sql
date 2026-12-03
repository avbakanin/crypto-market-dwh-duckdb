-- One row per monitored subject (signals/monitor.py): a forward-test version or a candidate
-- rule, with its calibration (predicted against realized net), outcomes late and missed
-- days, from data/signals/monitor/status.json (the morning run; as_of is its day). alerts:
-- the kinds in alert now (calibration, lag), the thresholds are the monitor's.

with files as (

    select content::json as doc
    from {{ text_files(var('monitor_status_glob')) }}

),

subjects as (

    select
        (doc ->> 'as_of')::date as as_of,
        (doc ->> 'labels_through')::date as labels_through,
        unnest(cast(doc -> 'subjects' as json[])) as s
    from files

)

select
    as_of,
    labels_through,
    s ->> 'stream' as stream,
    s ->> 'subject' as subject,
    s ->> 'subject_text' as subject_text,
    (s ->> 'days_logged')::integer as days_logged,
    (s ->> 'closed')::integer as closed_entries,
    (s ->> 'closed_days')::integer as closed_days,
    (s ->> 'predicted')::double as predicted_net,
    (s ->> 'realized')::double as realized_net,
    (s ->> 'ci_low')::double as ci_low,
    (s ->> 'ci_high')::double as ci_high,
    (s ->> 't_stat')::double as t_stat,
    (s ->> 'spearman')::double as spearman,
    (s ->> 'predicted_hit')::double as predicted_hit_rate,
    (s ->> 'realized_hit')::double as realized_hit_rate,
    (s ->> 'open')::integer as open_entries,
    (s ->> 'overdue')::integer as overdue_entries,
    (s ->> 'oldest_overdue_exit')::date as oldest_overdue_exit,
    (s ->> 'missed_days')::integer as missed_days,
    (s ->> 'missed_recent')::integer as missed_last_7d,
    (s ->> 'last_missed')::date as last_missed,
    nullif(s ->> 'alerts', '') as alerts
from subjects
