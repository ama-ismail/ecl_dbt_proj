-- Широкая историческая витрина всех метрик f_* (уровень сделка/клиент).
-- Метрики расположены в ПОРЯДКЕ ИХ ФОРМИРОВАНИЯ по графу зависимостей dbt
-- (топологический порядок f_*, виден в dbt lineage / dbt docs). Базой служит
-- f_lnk_client_deal; ниже идут метрики ярусами — от не зависящих ни от чего
-- (bal_to0adj, dflt_*_last_dt, dpd_basket, rem_duration) к итоговым
-- (reserves_pool_coef = pd·pd_macro·lgd·ead → reserves_amount).
-- Все источники подключены через ref() (dbt lineage). deal-метрики джойнятся по
-- (report_dt, deal_id, deal_dep_id), клиентские — по (report_dt, cli_id, cli_dep_id).
-- Аналог динамического ecl__dm_reserves_chk (VIEW).
{{ config(materialized='view', unique_key=none) }}

{#- Метрики в топологическом порядке сборки (из графа зависимостей dbt).
    grain: 'deal' — джойн по сделке, 'cli' — по клиенту.
    Чтобы добавить/переставить метрику — правится только этот список:
    из него генерируются и колонки select, и left join'ы. -#}
{% set metrics = [
    ('f_bal_to0adj',                     'deal'),
    ('f_dflt_dpd_last_dt',               'deal'),
    ('f_dflt_fraud_last_dt',             'deal'),
    ('f_dflt_restr_last_dt',             'deal'),
    ('f_dpd_basket',                     'deal'),
    ('f_rem_duration',                   'deal'),
    ('f_branch_sgmnt',                   'deal'),
    ('f_dflt_bankruptcy_last_dt',        'cli'),
    ('f_dflt_court_last_dt',             'cli'),
    ('f_indv_signfcnt',                  'deal'),
    ('f_main_pledge_allocated_mrkt_val', 'deal'),
    ('f_prdct_sgmnt',                    'deal'),
    ('f_dflt_0verall_last_dt',           'deal'),
    ('f_main_pledge',                    'deal'),
    ('f_cure_deals_list',                'deal'),
    ('f_lgd_given_pledge_realization',   'deal'),
    ('f_months_since_last_dflt',         'deal'),
    ('f_months_in_dflt',                 'deal'),
    ('f_stage',                          'deal'),
    ('f_bucket',                         'deal'),
    ('f_lgd',                            'deal'),
    ('f_rem_duration_4qmin_adj',         'deal'),
    ('f_ead',                            'deal'),
    ('f_pd',                             'deal'),
    ('f_pd_macro',                       'deal'),
    ('f_reserves_pool_coef',             'deal'),
    ('f_reserves_amount',                'deal'),
] %}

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
{%- for m, grain in metrics %}
    , {{ m[2:] }}.metric_val as {{ m[2:] }}
{%- endfor %}
from base b
{% for m, grain in metrics %}
left join {{ ref(m) }} {{ m[2:] }}
    on {{ m[2:] }}.report_dt = b.report_dt
{%- if grain == 'cli' %}
   and {{ m[2:] }}.cli_id = b.cli_id
   and {{ m[2:] }}.cli_dep_id = b.cli_dep_id
{%- else %}
   and {{ m[2:] }}.deal_id = b.deal_id
   and {{ m[2:] }}.deal_dep_id = b.deal_dep_id
{%- endif %}
{% endfor %}
