-- Учётная запись клиента, версия на report_dt (SCD2 as-of).
with src as (
    {{ as_of_snapshot(ref('snp_g_cli')) }}
)
select
    dep_id::int  as dep_id,
    id::bigint   as id,
    jurfl::varchar(1)   as jurfl,
    pboyulfl::varchar(1) as pboyulfl,
    decease_date::timestamp as decease_date
from src
