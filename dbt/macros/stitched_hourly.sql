{#
    The archive and API hours of one hourly series, stitched: the archive where it has the
    hour, the API for the hours after (the archive publishes a day the morning after). One
    row per key; `source` says which, `_batch_id` is the staging row's batch.

    Incremental (delete+insert on the key): a run reads only the staging rows of batches
    newer than the newest of their own source already in the table, and they replace the
    rows of their keys:
    - a new archive batch (the daily file, or extract_archive --refetch-month restating a
      month: the archive staging gives its rows the new batch) replaces whatever the table
      had for its hours, an API row included;
    - a new API batch brings its hours unless the archive (all of it, not only the new
      batches) has them; a refetched API hour replaces the older API row.
    Each landing-zone dataset loads its batches in order (ingestion/datasets.py), so a
    batch is never older than one already read from its source. Neither staging loses a
    key, so the table never has to drop one. A full rebuild gives the same rows
    (docs/source_notes.md, note 151).
#}
{% macro stitched_hourly(archive_ref, api_ref, keys, archive_columns, api_columns) %}

with archive as (

    select {{ archive_columns | join(', ') }}, _batch_id
    from {{ archive_ref }}
    {% if is_incremental() %}
    where _batch_id > {{ stitched_batch_floor('archive') }}
    {% endif %}

),

api as (

    select {{ api_columns | join(', ') }}, a._batch_id
    from {{ api_ref }} as a
    where not exists (
        select 1 from {{ archive_ref }} as archive_hour
        where {% for key in keys %}archive_hour.{{ key }} = a.{{ key }}{% if not loop.last %} and {% endif %}{% endfor %}
    )
    {% if is_incremental() %}
        and a._batch_id > {{ stitched_batch_floor('api') }}
    {% endif %}

)

select *, 'archive' as source from archive
union all
select *, 'api' as source from api

{% endmacro %}


{# The newest batch of a source in the table ('' when it has none: every batch is newer). #}
{% macro stitched_batch_floor(source) -%}
    (select coalesce(max(_batch_id), '') from {{ this }} where source = '{{ source }}')
{%- endmacro %}
