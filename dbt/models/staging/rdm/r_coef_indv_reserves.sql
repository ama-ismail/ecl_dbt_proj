-- Индивидуальные коэффициенты резервов из rdmmesh (заменяет генерируемый источник ecl_gen).
-- Контракт: report_dt, deal_id, deal_dep_id, deal_no, refer_id, metric_val, valid_from, valid_to.
{{ config(materialized='table') }}
select
    report_dt::date                as report_dt,
    deal_id::integer               as deal_id,
    deal_dep_id::integer           as deal_dep_id,
    deal_no                        as deal_no,
    refer_id                       as refer_id,
    metric_val::numeric(18,4)      as metric_val,
    valid_from::date               as valid_from,
    valid_to::date                 as valid_to
from {{ source('rdm', 'rdm__r_coefs__r_coef_indv_reserves') }}
