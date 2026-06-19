-- Коэффициенты PD из rdmmesh (заменяет seed). Контракт seed: estimation_mnth, product_id, branch_id,
-- bucket, remaining_duration, metric_val, load_dttm.
{{ config(materialized='table') }}
select
    estimation_mnth::date          as estimation_mnth,
    product_id::integer            as product_id,
    branch_id::integer             as branch_id,
    bucket::integer                as bucket,
    remaining_duration::integer    as remaining_duration,
    metric_val::numeric            as metric_val,
    load_dttm::timestamptz::date   as load_dttm
from {{ source('rdm', 'rdm__r_coefs__r_coef_pd') }}
