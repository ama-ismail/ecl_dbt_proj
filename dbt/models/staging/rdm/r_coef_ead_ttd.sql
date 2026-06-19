-- Коэффициенты EAD/TTD из rdmmesh (заменяет seed).
-- Контракт: estimation_mnth, product_id, bucket, ttd, metric_val, load_dttm.
{{ config(materialized='table') }}
select
    estimation_mnth::date          as estimation_mnth,
    product_id::integer            as product_id,
    bucket::integer                as bucket,
    ttd::integer                   as ttd,
    metric_val::numeric            as metric_val,
    load_dttm::timestamptz::date   as load_dttm
from {{ source('rdm', 'rdm__r_coefs__r_coef_ead_ttd') }}
