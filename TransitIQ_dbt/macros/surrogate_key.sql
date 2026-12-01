{% macro sk(expr) %}
    convert(bigint, substring(hashbytes('SHA2_256', cast({{ expr }} as varchar(400))), 1, 8))
{% endmacro %}