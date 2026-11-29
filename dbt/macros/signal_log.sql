{#
  Files the Python steps write, as a relation (filename, content): the signal log
  (data/signals/log/*.json, signals/run.py), the candidates' status
  (data/signals/candidates/status.json, signals/candidates.py) and the hypothesis engine's
  run manifests (data/research/engine/*/manifest.json, research/engine.py). Before the
  first file exists read_text would fail on the empty glob: then an empty relation of the
  same shape.
#}
{% macro text_files(glob) %}
    {%- set found = 0 -%}
    {%- if execute -%}
        {%- set found = run_query("select count(*) from glob('" ~ glob ~ "')").columns[0].values()[0] -%}
    {%- endif -%}
    {%- if found > 0 -%}
        (select filename, content from read_text('{{ glob }}'))
    {%- else -%}
        (select null::varchar as filename, null::varchar as content where false)
    {%- endif -%}
{% endmacro %}

{% macro signal_log_files() %}
    {{- text_files(var('signals_log_glob')) -}}
{% endmacro %}
