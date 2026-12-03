{{ config(severity='warn', store_failures_as='table', alias='dq_um_funding_interval_gaps') }}

-- Warn: archive settlements followed by a step longer than the interval allows: a skipped
-- settlement or a missing month. Interval changes, hours Binance skipped for the whole
-- exchange and listing gaps are expected and stay out of the warning;
-- dq_um_funding_irregular_steps has every kind.

select *
from {{ ref('dq_um_funding_irregular_steps') }}
where step_kind = 'missed_settlement'
