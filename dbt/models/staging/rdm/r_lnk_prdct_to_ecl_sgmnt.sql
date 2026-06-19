-- Связь продукт→ECL-сегмент из rdmmesh (заменяет seed). Контракт: id, product_code, name_ru, product_sgmnt_id, valid_*.
{{ config(materialized='table') }}
select
    id::integer            as id,
    product_code           as product_code,
    nullif(label, '')      as name_ru,
    product_sgmnt_id::integer as product_sgmnt_id,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_product__r_lnk_prdct_to_ecl_sgmnt') }}
