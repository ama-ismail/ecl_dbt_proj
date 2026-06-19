-- Связь залог→группа из rdmmesh (заменяет seed). Контракт: id, pledge_code, name_ru, pledge_group_id, valid_*.
{{ config(materialized='table') }}
select
    id::integer            as id,
    pledge_code            as pledge_code,
    nullif(label, '')      as name_ru,
    pledge_group_id::integer as pledge_group_id,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_pledge__r_lnk_pledge_to_ecl_group') }}
