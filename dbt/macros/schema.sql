{# Используем кастомное имя схемы (ecl__stg / ecl__calc / ecl__snap) дословно,
   без префикса target.schema — чтобы физические схемы совпадали с оригиналом. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
