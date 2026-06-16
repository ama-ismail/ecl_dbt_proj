-- Договор кредита (todate = конец графика), версия на report_dt (SCD2 as-of).
with src as (
    {{ as_of_snapshot(ref('snp_l_dea')) }}
)
select
    dep_id::int  as dep_id,
    id::bigint   as id,
    todate::timestamp as todate
from src
