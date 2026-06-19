-- Коэффициенты LGD из rdmmesh (заменяет seed).
-- Контракт: estimation_mnth, pledge_group_id, remaining_duration, metric_val, load_dttm.
{{ config(materialized='table') }}
select
    estimation_mnth::date          as estimation_mnth,
    pledge_group_id::integer       as pledge_group_id,
    remaining_duration::integer    as remaining_duration,
    metric_val::numeric            as metric_val,
    load_dttm::timestamptz::date   as load_dttm
from {{ source('rdm', 'rdm__r_coefs__r_coef_lgd') }}
