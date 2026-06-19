-- Справочник филиальных сегментов из rdmmesh (заменяет одноимённый seed).
-- Контракт колонок сохранён: id, name_ru, valid_from, valid_to. name_ru = label rdmmesh.
{{ config(materialized='table') }}
select
    id::integer            as id,
    nullif(label, '')      as name_ru,
    valid_from::date       as valid_from,
    valid_to::date         as valid_to
from {{ source('rdm', 'rdm__r_branch__r_ecl_branch_sgmnt') }}
