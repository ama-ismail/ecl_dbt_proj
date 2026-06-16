-- Связь залог↔договор, версия на report_dt (SCD2 as-of).
with src as (
    {{ as_of_snapshot(ref('snp_l_mrtdea')) }}
)
select
    dea_dep_id::int  as dea_dep_id,
    dea_id::bigint   as dea_id,
    mrt_dep_id::int  as mrt_dep_id,
    mrt_id::bigint   as mrt_id,
    amount::numeric(18,2) as amount,
    val_id::int      as val_id
from src
