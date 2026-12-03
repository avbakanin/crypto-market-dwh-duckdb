-- USD-M hourly candles of the universe: the archive where it has the hour, the API for
-- the hours after (the archive publishes a day the morning after). One row per (symbol,
-- open_time); `source` says which. Where both have an hour they must agree
-- (tests/um/assert_um_klines_archive_matches_api.sql).
-- Incremental by staging batch (macros/stitched_hourly.sql): the full rebuild of the
-- 16M hours took up to 13 minutes of the 20 a dbt build may run (2026-12-01 21:07 UTC).
{{ config(
    materialized='incremental',
    unique_key=['symbol', 'open_time_ms'],
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

{% set columns = [
    'symbol', 'open_time', 'close_time', 'open_price', 'high_price', 'low_price',
    'close_price', 'base_volume', 'quote_volume', 'trade_count', 'taker_buy_base_volume',
    'taker_buy_quote_volume', 'open_time_ms',
] %}

{{ stitched_hourly(
    ref('stg_binance__um_archive_klines_1h'), ref('stg_binance__um_api_klines_1h'),
    ['symbol', 'open_time_ms'], columns, columns
) }}
