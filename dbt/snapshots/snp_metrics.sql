-- SCD2-история метрик (knowledge-time): снапшоты ПОВЕРХ живых мартов ecl__calc.f_*.
-- Живые марты не меняются. Стратегия check по metric_val: новая версия только при
-- РЕАЛЬНОМ изменении значения (идемпотентный повтор версию не плодит). target_schema=ecl__hist.
-- Запуск: dbt snapshot --select tag:metric_history (после построения мартов).
-- ВНИМАНИЕ: файл сгенерирован — список метрик соответствует dm_reserves_chk.


{% snapshot snp_f_bal_to0adj %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_bal_to0adj') }}
{% endsnapshot %}


{% snapshot snp_f_dflt_dpd_last_dt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_dflt_dpd_last_dt') }}
{% endsnapshot %}


{% snapshot snp_f_dflt_fraud_last_dt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_dflt_fraud_last_dt') }}
{% endsnapshot %}


{% snapshot snp_f_dflt_restr_last_dt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_dflt_restr_last_dt') }}
{% endsnapshot %}


{% snapshot snp_f_dpd_basket %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_dpd_basket') }}
{% endsnapshot %}


{% snapshot snp_f_rem_duration %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_rem_duration') }}
{% endsnapshot %}


{% snapshot snp_f_branch_sgmnt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_branch_sgmnt') }}
{% endsnapshot %}


{% snapshot snp_f_indv_signfcnt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_indv_signfcnt') }}
{% endsnapshot %}


{% snapshot snp_f_main_pledge_allocated_mrkt_val %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_main_pledge_allocated_mrkt_val') }}
{% endsnapshot %}


{% snapshot snp_f_prdct_sgmnt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_prdct_sgmnt') }}
{% endsnapshot %}


{% snapshot snp_f_dflt_0verall_last_dt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_dflt_0verall_last_dt') }}
{% endsnapshot %}


{% snapshot snp_f_main_pledge %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_main_pledge') }}
{% endsnapshot %}


{% snapshot snp_f_cure_deals_list %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_cure_deals_list') }}
{% endsnapshot %}


{% snapshot snp_f_lgd_given_pledge_realization %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_lgd_given_pledge_realization') }}
{% endsnapshot %}


{% snapshot snp_f_months_since_last_dflt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_months_since_last_dflt') }}
{% endsnapshot %}


{% snapshot snp_f_months_in_dflt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_months_in_dflt') }}
{% endsnapshot %}


{% snapshot snp_f_stage %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_stage') }}
{% endsnapshot %}


{% snapshot snp_f_bucket %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_bucket') }}
{% endsnapshot %}


{% snapshot snp_f_lgd %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_lgd') }}
{% endsnapshot %}


{% snapshot snp_f_rem_duration_4qmin_adj %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_rem_duration_4qmin_adj') }}
{% endsnapshot %}


{% snapshot snp_f_ead %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_ead') }}
{% endsnapshot %}


{% snapshot snp_f_pd %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_pd') }}
{% endsnapshot %}


{% snapshot snp_f_pd_macro %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_pd_macro') }}
{% endsnapshot %}


{% snapshot snp_f_reserves_pool_coef %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_reserves_pool_coef') }}
{% endsnapshot %}


{% snapshot snp_f_reserves_amount %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','deal_id','deal_dep_id']) }} as snap_key, *
from {{ ref('f_reserves_amount') }}
{% endsnapshot %}


{% snapshot snp_f_dflt_bankruptcy_last_dt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','cli_id','cli_dep_id']) }} as snap_key, *
from {{ ref('f_dflt_bankruptcy_last_dt') }}
{% endsnapshot %}


{% snapshot snp_f_dflt_court_last_dt %}
{{ config(
    target_schema='ecl__hist',
    unique_key='snap_key',
    strategy='check',
    check_cols=['metric_val'],
    tags=['metric_history']
) }}
select {{ dbt_utils.generate_surrogate_key(['report_dt','cli_id','cli_dep_id']) }} as snap_key, *
from {{ ref('f_dflt_court_last_dt') }}
{% endsnapshot %}
