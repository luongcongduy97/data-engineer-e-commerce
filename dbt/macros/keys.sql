{#- Deterministic surrogate key: the same natural key always hashes to the same value,
    so dimensions can be rebuilt from scratch without breaking incremental facts. -#}
{% macro surrogate_key(columns) -%}
    md5(concat_ws('|'
        {%- for column in columns %},
        coalesce(cast({{ column }} as varchar), '<null>')
        {%- endfor %}
    ))
{%- endmacro %}

{#- Key of the "unknown" member that every dimension carries. -#}
{% macro unknown_key() -%}
    '{{ var("unknown_key") }}'
{%- endmacro %}
