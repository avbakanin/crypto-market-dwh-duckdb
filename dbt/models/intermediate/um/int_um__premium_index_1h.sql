-- USD-M hourly premium index of the universe: the archive where it has the hour, the API
-- for the hours after. One row per (symbol, open_time); `source` says which. Where both
-- have an hour they must agree (tests/um/assert_um_premium_archive_matches_api.sql).
-- Incremental by staging batch (macros/stitched_hourly.sql).
{{ config(
    materialized='incremental',
    unique_key=['symbol', 'open_time_ms'],
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

{% set columns = [
    'symbol', 'open_time', 'open_premium', 'high_premium', 'low_premium', 'close_premium',
    'sample_count', 'open_time_ms',
] %}

{{ stitched_hourly(
    ref('stg_binance__um_archive_premium_index_1h'),
    ref('stg_binance__um_api_premium_index_1h'),
    ['symbol', 'open_time_ms'], columns, columns
) }}
