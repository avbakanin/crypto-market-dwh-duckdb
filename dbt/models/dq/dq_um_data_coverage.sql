-- How far each dataset of the signal system reaches (USD-M archive and API tail, spot,
-- book depth, liquidations, market regime), one row per dataset (its landing-zone name):
-- the dashboard's coverage table, next to dq_data_coverage (the first study's datasets,
-- compared row by row with the Snowflake baseline, so kept apart). data_from and data_to
-- are moments: the first and last point of the series, for a candle its end (open + its
-- interval), for a daily market value the end of its day. symbol_count: contracts, spot
-- pairs, or series (currency, FRED series; 1 for the stablecoin supply and CoinMetrics).
-- A view: the reading session's TimeZone must not matter, so days become UTC midnights
-- explicitly and a candle day is 24 hours (calendar arithmetic follows the TimeZone).
-- Every dataset gets a row even when its staging model is empty (row_count 0).

{%- set candles = [
    ('um_archive_klines_1d', 'stg_binance__um_archive_klines_1d', '24 hours'),
    ('um_archive_klines_1h', 'stg_binance__um_archive_klines_1h', '1 hour'),
    ('um_api_klines_1h', 'stg_binance__um_api_klines_1h', '1 hour'),
    ('um_archive_premium_index_1h', 'stg_binance__um_archive_premium_index_1h', '1 hour'),
    ('um_api_premium_index_1h', 'stg_binance__um_api_premium_index_1h', '1 hour'),
    ('spot_archive_klines_1d', 'stg_binance__spot_archive_klines_1d', '24 hours'),
] %}
{%- set points = [
    ('um_archive_funding_rate', 'stg_binance__um_archive_funding_rate', 'contract_symbol', 'funding_hour'),
    ('um_api_funding_rate', 'stg_binance__um_api_funding_rate', 'contract_symbol', 'funding_hour'),
    ('um_archive_metrics_1h', 'stg_binance__um_archive_metrics_1h', 'contract_symbol', 'snapshot_time'),
    ('um_api_metrics_1h', 'stg_binance__um_api_metrics_1h', 'contract_symbol', 'snapshot_time'),
    ('um_archive_book_depth_1h', 'stg_binance__um_archive_book_depth_1h', 'contract_symbol', 'snapshot_time'),
    ('um_liquidations', 'stg_binance__um_liquidations', 'contract_symbol', 'trade_time'),
] %}
{%- set days = [
    ('deribit_dvol_1d', 'stg_market__deribit_dvol_1d', 'currency', 'trade_date'),
    ('fred_daily', 'stg_market__fred_daily', 'series_id', 'observation_date'),
    ('defillama_stablecoins_1d', 'stg_market__stablecoins_1d', "'stablecoins'", 'trade_date'),
    ('coinmetrics_btc_1d', 'stg_btc__coinmetrics_1d', "'btc'", 'metric_date'),
] %}
{%- set names = candles | map(attribute=0) | list
    + points | map(attribute=0) | list
    + days | map(attribute=0) | list %}

with datasets as (

    select dataset
    from (values
        {%- for name in names %}
        ('{{ name }}'){{ ',' if not loop.last }}
        {%- endfor %}
    ) as v(dataset)

),

stats as (

    -- An aggregate without group by returns a row even on an empty table: count 0.
    {%- for name, model, interval in candles %}
    select
        '{{ name }}' as dataset,
        count(*) as row_count,
        count(distinct symbol) as symbol_count,
        min(open_time) as data_from,
        max(open_time) + interval {{ interval }} as data_to,
        max(_batch_id) as latest_batch_id
    from {{ ref(model) }}
    union all
    {%- endfor %}
    {%- for name, model, symbol, moment in points %}
    select
        '{{ name }}',
        count(*),
        count(distinct {{ symbol }}),
        min({{ moment }}),
        max({{ moment }}),
        max(_batch_id)
    from {{ ref(model) }}
    union all
    {%- endfor %}
    {%- for name, model, series, day in days %}
    select
        '{{ name }}',
        count(*),
        count(distinct {{ series }}),
        min({{ day }})::timestamp at time zone 'UTC',
        (max({{ day }})::timestamp + interval 1 day) at time zone 'UTC',
        max(_batch_id)
    from {{ ref(model) }}
    {{- ' union all' if not loop.last }}
    {%- endfor %}

)

select
    datasets.dataset,
    coalesce(stats.row_count, 0) as row_count,
    coalesce(stats.symbol_count, 0) as symbol_count,
    stats.data_from,
    stats.data_to,
    stats.latest_batch_id
from datasets
left join stats
    on datasets.dataset = stats.dataset
