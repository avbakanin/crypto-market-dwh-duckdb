{{ config(severity='warn', store_failures_as='table', alias='dq_um_funding_interval_gaps') }}

-- Warn: archive settlements followed by a step longer than the interval allows: a skipped
-- settlement or a missing month. Interval changes (Binance moving a contract onto a new
-- grid) are expected and stay out of the warning; dq_um_funding_irregular_steps has both.

select *
from {{ ref('dq_um_funding_irregular_steps') }}
where step_kind = 'missed_settlement'
