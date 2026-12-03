-- The monitor's alerts in force on its day (signals/monitor.py): states (calibration, drift,
-- lag) and recent missed days (events, told once), from data/signals/monitor/status.json.

with files as (

    select content::json as doc
    from {{ text_files(var('monitor_status_glob')) }}

),

alerts as (

    select
        (doc ->> 'as_of')::date as as_of,
        unnest(cast(doc -> 'alerts' as json[])) as a
    from files

)

select
    as_of,
    a ->> 'key' as alert_key,
    split_part(a ->> 'key', ':', 1) as alert_kind,
    a ->> 'text' as alert_text,
    (a ->> 'event')::boolean as is_event
from alerts
