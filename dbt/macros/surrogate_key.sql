{#-
  Deterministic md5 surrogate key over a list of columns. NULLs are encoded
  explicitly so (NULL, 'a') and ('a', NULL) hash differently. Implemented
  locally to keep the project free of package dependencies.
-#}
{% macro surrogate_key(columns) -%}
    md5(concat_ws('||'
    {%- for col in columns %},
        coalesce(cast({{ col }} as varchar), '_null_')
    {%- endfor %}
    ))
{%- endmacro %}
