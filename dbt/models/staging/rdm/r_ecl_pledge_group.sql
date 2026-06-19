-- Справочник залоговых групп из rdmmesh (заменяет seed). Контракт: id, name_ru, pledge_priority, valid_*.
{{ config(materialized='table') }}
select
    id::integer            as id,
    nullif(label, '')      as name_ru,
    pledge_priority::integer as pledge_priority,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_pledge__r_ecl_pledge_group') }}
