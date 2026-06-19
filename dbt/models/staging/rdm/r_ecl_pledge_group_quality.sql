-- Качество залоговых групп из rdmmesh (заменяет seed). Контракт: id, pledge_group_id, name_ru, metric_val, valid_*.
{{ config(materialized='table') }}
select
    id::integer            as id,
    pledge_group_id::integer as pledge_group_id,
    nullif(label, '')      as name_ru,
    metric_val::numeric(18,6) as metric_val,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_pledge__r_ecl_pledge_group_quality') }}
