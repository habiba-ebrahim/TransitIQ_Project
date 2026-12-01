
{% macro safe_col(relation, name) %}
    {%- if execute -%}
        {%- set cols = adapter.get_columns_in_relation(relation) | map(attribute='name') | map('lower') | list -%}
        {%- if name | lower in cols -%}
            [{{ name }}]
        {%- else -%}
            cast(null as nvarchar(4000))
        {%- endif -%}
    {%- else -%}
        cast(null as nvarchar(4000))
    {%- endif -%}
{% endmacro %}

{% macro clean(relation, name) %}
    nullif(ltrim(rtrim({{ safe_col(relation, name) }})), '')
{% endmacro %}

{% macro to_int(relation, name) %}
    try_cast({{ clean(relation, name) }} as int)
{% endmacro %}

{% macro to_dec(relation, name, precision=9, scale=6) %}
    try_cast({{ clean(relation, name) }} as decimal({{ precision }}, {{ scale }}))
{% endmacro %}

{% macro to_date_ymd(relation, name) %}
    try_convert(date, {{ clean(relation, name) }}, 112)
{% endmacro %}

{# GTFS times can exceed 24:00:00 (service after midnight), so convert to seconds #}
{% macro to_seconds(relation, name) %}
    {%- set c = clean(relation, name) -%}
    (
        try_cast(left({{ c }}, nullif(charindex(':', {{ c }}), 0) - 1) as int) * 3600
      + try_cast(substring({{ c }}, nullif(charindex(':', {{ c }}), 0) + 1, 2) as int) * 60
      + try_cast(right({{ c }}, 2) as int)
    )
{% endmacro %}