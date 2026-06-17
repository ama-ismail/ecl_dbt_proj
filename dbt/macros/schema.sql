{# Имя схемы по слоям. В прод-таргетах (dev/prod) — кастомное имя дословно
   (ecl__stg / ecl__calc / ecl__snap), чтобы физические схемы совпадали с оригиналом.

   В сценарном таргете (target.name == 'scen') ВСЕ ВЫЧИСЛЯЕМЫЕ модели (staging + marts,
   включая f_lnk_client_deal и dm_reserves_chk) перенаправляются в одну схему ecl__scen.
   Источники (sources), сиды (resource_type='seed', живут в ecl__stg) и снапшоты
   (resource_type='snapshot', ecl__snap) НЕ переносятся — сценарный прогон читает их
   read-only и не пересобирает (запуск с --select staging marts). #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- elif target.name == 'scen' and node.resource_type == 'model' -%}
        {{ var('scen_schema', 'ecl__scen') }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
