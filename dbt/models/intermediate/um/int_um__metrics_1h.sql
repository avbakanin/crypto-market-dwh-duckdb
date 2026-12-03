-- USD-M hourly open interest and long/short ratios of the universe: the archive where it
-- has the hour (exact ratios), the API for the hours after (ratios from rounded shares,
-- note 130). One row per (contract, hour); the taker ratio comes with the archive only
-- (the klines' taker volume is the full series). snapshot_lag_minutes: 5 where the
-- archive's value is the snapshot 5 minutes past the hour (before 2026-11-16, note 137).
-- Incremental by staging batch (macros/stitched_hourly.sql).
{{ config(
    materialized='incremental',
    unique_key=['contract_symbol', 'snapshot_time_ms'],
    incremental_strategy='delete+insert',
    on_schema_change='fail'
) }}

{% set shared = [
    'contract_symbol', 'snapshot_time', 'open_interest', 'open_interest_usdt',
    'top_account_ratio', 'top_position_ratio', 'global_account_ratio',
] %}

{{ stitched_hourly(
    ref('stg_binance__um_archive_metrics_1h'), ref('stg_binance__um_api_metrics_1h'),
    ['contract_symbol', 'snapshot_time_ms'],
    shared + ['taker_buy_sell_ratio', 'snapshot_lag_minutes', 'snapshot_time_ms'],
    shared + [
        'null::decimal(38, 12) as taker_buy_sell_ratio', '0 as snapshot_lag_minutes',
        'snapshot_time_ms',
    ]
) }}
