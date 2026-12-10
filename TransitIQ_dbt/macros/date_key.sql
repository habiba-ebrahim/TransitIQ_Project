{# yyyymmdd smart key for a date/datetime expression; -1 = unknown member of dim_date #}
{% macro date_key(expr) %}
    coalesce(year({{ expr }}) * 10000 + month({{ expr }}) * 100 + day({{ expr }}), -1)
{% endmacro %}
