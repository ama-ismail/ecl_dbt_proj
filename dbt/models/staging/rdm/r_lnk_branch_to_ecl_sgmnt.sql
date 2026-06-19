-- Связь филиал→ECL-сегмент из rdmmesh (заменяет seed). Контракт: id, branch_code, name_ru, branch_sgmnt_id, valid_*.
{{ config(materialized='table') }}
select
    id::integer            as id,
    branch_code            as branch_code,
    nullif(label, '')      as name_ru,
    branch_sgmnt_id::integer as branch_sgmnt_id,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_branch__r_lnk_branch_to_ecl_sgmnt') }}
