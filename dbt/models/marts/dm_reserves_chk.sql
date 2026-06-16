-- Широкая историческая витрина всех метрик f_* (уровень сделка/клиент).
-- Состав метрик ОТКРЫВАЕТСЯ ДИНАМИЧЕСКИ из графа зависимостей dbt (макрос
-- dm_reserves_metrics): добавление/удаление модели f_* автоматически меняет
-- набор колонок и left join'ов — править список здесь не нужно. Порядок —
-- топологический (порядок формирования по lineage); грань (deal/cli) выводится
-- из unique_key метрики. Аналог динамического ecl__dm_reserves_chk (VIEW).
--
-- ВАЖНО (ограничение dbt): переменная graph заполнена только на фазе execute.
-- Динамические зависимости в join'ах задаются НЕ через ref() (dbt запрещает
-- динамический ref() — "ref() within a conditional block"), а через полное имя
-- реляции из манифеста. Поэтому корректный порядок сборки этого VIEW обеспечивают
-- ДВА СТАТИЧЕСКИХ ЯКОРЯ: f_lnk_client_deal (база, ниже в FROM) и f_reserves_amount
-- (терминальная метрика — её предки по графу покрывают ВСЕ метрики витрины).
-- Они задают рёбра DAG; сами join'ы резолвятся на execute, когда таблицы построены.
-- depends_on: {{ ref('f_reserves_amount') }}
{{ config(materialized='view', unique_key=none) }}

{%- set metrics = dm_reserves_metrics() -%}

with base as (
    select report_dt, deal_id, deal_dep_id, deal_no, refer_id, cli_id, cli_dep_id, cli_biin
    from {{ ref('f_lnk_client_deal') }}
)
select
    b.report_dt,
    b.deal_id,
    b.deal_dep_id,
    b.deal_no,
    b.refer_id,
    b.cli_id,
    b.cli_dep_id,
    b.cli_biin
{%- for name, grain, relation in metrics %}
    , {{ name[2:] }}.metric_val as {{ name[2:] }}
{%- endfor %}
from base b
{% for name, grain, relation in metrics %}
left join {{ relation }} {{ name[2:] }}
    on {{ name[2:] }}.report_dt = b.report_dt
{%- if grain == 'cli' %}
   and {{ name[2:] }}.cli_id = b.cli_id
   and {{ name[2:] }}.cli_dep_id = b.cli_dep_id
{%- else %}
   and {{ name[2:] }}.deal_id = b.deal_id
   and {{ name[2:] }}.deal_dep_id = b.deal_dep_id
{%- endif %}
{% endfor %}
