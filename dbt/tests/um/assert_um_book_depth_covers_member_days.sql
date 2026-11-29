{{ config(severity='warn', store_failures_as='table', alias='dq_um_book_depth_member_gaps') }}

-- Warn: member days from 2023 (the archive's first book depth) up to D-2 (archive only,
-- no API tail) without a snapshot in each of the 24 hours. Counted on the daily model
-- (its hours_present): a distinct over the 60M hourly rows took minutes at every run.

{{ um_member_day_gaps(
    ref('int_um__book_depth_daily'), 'contract_symbol', 'trade_date',
    "date '2023-01-01'", 'current_date - 2', hours_expr='sum(hours_present)'
) }}
