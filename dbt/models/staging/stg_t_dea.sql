-- Договоры/сделки, версия источника, актуальная на report_dt (SCD2 as-of).
with src as (
    {{ as_of_snapshot(ref('snp_t_dea')) }}
)
select
    dep_id::int        as dep_id,
    id::bigint         as id,
    dcl_id::int        as dcl_id,
    cli_dep_id::int    as cli_dep_id,
    cli_id::bigint     as cli_id,
    sdok::numeric(18,2) as sdok,
    fromdate::timestamp as fromdate,
    refer::varchar(60) as refer,
    bal_dep_id::int    as bal_dep_id
from src
