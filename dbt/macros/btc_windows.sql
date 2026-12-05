{# A trailing window of `days` rows on the dense daily calendar of int_btc__features_daily,
   NULL unless every day of it has a close. #}
{% macro btc_full_window(expr, days) -%}
    case when count(close_price) over (order by trade_date rows between {{ days - 1 }} preceding and current row) = {{ days }}
        then {{ expr }} over (order by trade_date rows between {{ days - 1 }} preceding and current row) end
{%- endmacro %}


{# A trailing window of n hours on the dense hourly grid of int_btc__features_3h, NULL
   unless `column` is present in every hour of it. #}
{% macro btc_hours_window(expr, column, n) -%}
    case when count({{ column }}) over (order by open_time rows between {{ n - 1 }} preceding and current row) = {{ n }}
        then {{ expr }} over (order by open_time rows between {{ n - 1 }} preceding and current row) end
{%- endmacro %}


{# A trailing window of `days` metric days on the dense calendar of int_btc__onchain_daily,
   NULL unless `column` is present on every day of it. #}
{% macro btc_metric_window(expr, column, days) -%}
    case when count({{ column }}) over (order by metric_date rows between {{ days - 1 }} preceding and current row) = {{ days }}
        then {{ expr }} over (order by metric_date rows between {{ days - 1 }} preceding and current row) end
{%- endmacro %}
