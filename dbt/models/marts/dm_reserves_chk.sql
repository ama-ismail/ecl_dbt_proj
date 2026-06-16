-- Широкая историческая витрина всех метрик f_* (уровень сделка/клиент).
-- Собирается LEFT JOIN-ами на базе f_lnk_client_deal по (report_dt, deal_id, deal_dep_id)
-- и (report_dt, cli_id, cli_dep_id) для клиентских метрик. Аналог ecl__dm_reserves_chk (VIEW).
{{ config(materialized='view', unique_key=none) }}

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
    b.cli_biin,
    bal_to0adj.metric_val                       as bal_to0adj,
    rem_duration.metric_val                     as rem_duration,
    dflt_dpd_last_dt.metric_val                 as dflt_dpd_last_dt,
    dflt_restr_last_dt.metric_val               as dflt_restr_last_dt,
    dflt_fraud_last_dt.metric_val               as dflt_fraud_last_dt,
    dpd_basket.metric_val                       as dpd_basket,
    indv_signfcnt.metric_val                    as indv_signfcnt,
    dflt_bankruptcy_last_dt.metric_val          as dflt_bankruptcy_last_dt,
    dflt_court_last_dt.metric_val               as dflt_court_last_dt,
    prdct_sgmnt.metric_val                      as prdct_sgmnt,
    branch_sgmnt.metric_val                     as branch_sgmnt,
    main_pledge_allocated_mrkt_val.metric_val   as main_pledge_allocated_mrkt_val,
    dflt_0verall_last_dt.metric_val             as dflt_0verall_last_dt,
    main_pledge.metric_val                      as main_pledge,
    months_since_last_dflt.metric_val           as months_since_last_dflt,
    cure_deals_list.metric_val                  as cure_deals_list,
    lgd_given_pledge_realization.metric_val     as lgd_given_pledge_realization,
    months_in_dflt.metric_val                   as months_in_dflt,
    stage.metric_val                            as stage,
    bucket.metric_val                           as bucket,
    rem_duration_4qmin_adj.metric_val           as rem_duration_4qmin_adj,
    lgd.metric_val                              as lgd,
    pd.metric_val                               as pd,
    pd_macro.metric_val                         as pd_macro,
    ead.metric_val                              as ead,
    reserves_pool_coef.metric_val               as reserves_pool_coef,
    reserves_amount.metric_val                  as reserves_amount
from base b
{% set deal_metrics = [
    'f_bal_to0adj','f_rem_duration','f_dflt_dpd_last_dt','f_dflt_restr_last_dt','f_dflt_fraud_last_dt',
    'f_dpd_basket','f_indv_signfcnt','f_prdct_sgmnt','f_branch_sgmnt','f_main_pledge_allocated_mrkt_val',
    'f_dflt_0verall_last_dt','f_main_pledge','f_months_since_last_dflt','f_cure_deals_list',
    'f_lgd_given_pledge_realization','f_months_in_dflt','f_stage','f_bucket','f_rem_duration_4qmin_adj',
    'f_lgd','f_pd','f_pd_macro','f_ead','f_reserves_pool_coef','f_reserves_amount'
] %}
{% for m in deal_metrics %}
left join {{ ref(m) }} {{ m[2:] }}
    on {{ m[2:] }}.report_dt = b.report_dt
   and {{ m[2:] }}.deal_id = b.deal_id
   and {{ m[2:] }}.deal_dep_id = b.deal_dep_id
{% endfor %}
left join {{ ref('f_dflt_bankruptcy_last_dt') }} dflt_bankruptcy_last_dt
    on dflt_bankruptcy_last_dt.report_dt = b.report_dt
   and dflt_bankruptcy_last_dt.cli_id = b.cli_id
   and dflt_bankruptcy_last_dt.cli_dep_id = b.cli_dep_id
left join {{ ref('f_dflt_court_last_dt') }} dflt_court_last_dt
    on dflt_court_last_dt.report_dt = b.report_dt
   and dflt_court_last_dt.cli_id = b.cli_id
   and dflt_court_last_dt.cli_dep_id = b.cli_dep_id
