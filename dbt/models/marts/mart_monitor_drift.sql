-- The monitor's drift for the dashboard (signals/monitor.py, docs/forward_test.md).

select * from {{ ref('stg_signals__monitor_drift') }}
