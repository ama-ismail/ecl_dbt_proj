-- Справочник продуктовых сегментов из rdmmesh (заменяет seed). Контракт: id, name_ru, valid_*.
{{ config(materialized='table') }}
select
    id::integer            as id,
    nullif(label, '')      as name_ru,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_product__r_ecl_prdct_sgmnt') }}
