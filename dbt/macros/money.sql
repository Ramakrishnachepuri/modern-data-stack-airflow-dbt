{# Round a monetary expression to 2 decimals as DECIMAL(18,2). #}
{% macro money(expr) -%}
    round(cast({{ expr }} as decimal(18, 2)), 2)
{%- endmacro %}
