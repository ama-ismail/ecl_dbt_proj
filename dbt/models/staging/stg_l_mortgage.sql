-- Объекты залога, версия на report_dt (SCD2 as-of).
with src as (
    {{ as_of_snapshot(ref('snp_l_mortgage')) }}
)
select
    dep_id::int      as dep_id,
    id::bigint       as id,
    ens_id::int      as ens_id,
    mortg_cost::numeric(18,2)  as mortg_cost,
    market_cost::numeric(18,2) as market_cost,
    cli_dep_id::int  as cli_dep_id,
    cli_id::bigint   as cli_id
from src
