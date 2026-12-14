{#- Text field from a bronze JSON payload, trimmed, with empty strings as NULL. -#}
{% macro json_text(field, payload='payload') -%}
    nullif(trim({{ payload }} ->> '{{ field }}'), '')
{%- endmacro %}

{#- Timestamps arrive as ISO-8601, as "YYYY-MM-DD HH:MM:SS", or (from one legacy
    client) as "DD/MM/YYYY HH:MM:SS". Anything else becomes NULL. -#}
{% macro parse_timestamp(expression) -%}
    coalesce(
        try_strptime({{ expression }}, '%Y-%m-%dT%H:%M:%S'),
        try_strptime({{ expression }}, '%Y-%m-%d %H:%M:%S'),
        try_strptime({{ expression }}, '%d/%m/%Y %H:%M:%S')
    )
{%- endmacro %}

{#- Incremental watermark: highest bronze load id already processed by this model. -#}
{% macro max_loaded_id(column='_load_id') -%}
    (select coalesce(max({{ column }}), 0) from {{ this }})
{%- endmacro %}

{#- yyyymmdd integer key for the date dimension. -#}
{% macro date_key(expression) -%}
    cast(strftime({{ expression }}, '%Y%m%d') as integer)
{%- endmacro %}
