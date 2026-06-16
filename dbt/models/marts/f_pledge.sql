-- Группа и аллоцированная стоимость ОСНОВНОГО залога (row_number по pledge_priority).
-- Грань: (report_dt, dea_id, dea_dep_id). Учитывается только залог в статусе «Принят к учету».
{{ config(unique_key=['report_dt','dea_id','dea_dep_id']) }}
select
    {{ report_dt() }} as report_dt,
    ptf_pledge.dea_dep_id,
    ptf_pledge.dea_id,
    ptf_pledge.pledge_group_id,
    ptf_pledge.pg_group_name,
    ptf_pledge.cls_main_pledge_allocated_mrkt_val,
    now() as load_dttm
from (
    select
        md.dea_id,
        md.dea_dep_id,
        pcgl.pledge_group_id,
        pg.name_ru as pg_group_name,
        case
            when mm.mortg_cost is null or mm.mortg_cost = 0 then mm.market_cost
            else mm.market_cost * md.amount / mm.mortg_cost
        end as cls_main_pledge_allocated_mrkt_val,
        row_number() over (
            partition by md.dea_id, md.dea_dep_id
            order by pg.pledge_priority asc
        ) as rn
    from {{ ref('stg_l_mrtdea') }} md
    inner join {{ ref('stg_f_init_ptf') }} ptf
        on ptf.dea_id = md.dea_id and ptf.dep_id = md.dea_dep_id
    inner join {{ ref('stg_l_mortgage') }} mm
        on mm.id = md.mrt_id and mm.dep_id = md.mrt_dep_id
    inner join {{ source('ecl__stg', 't_procmem') }} pm
        on pm.ord_id = mm.id and pm.dep_id = mm.dep_id
    inner join {{ source('ecl__stg', 't_process') }} ps
        on ps.id = pm.id
    inner join {{ source('ecl__stg', 't_bop_stat_std') }} bs
        on bs.id = ps.bop_id and bs.nord = ps.nstat and bs."name" = 'Принят к учету'
    left join {{ ref('r_lnk_pledge_to_ecl_group') }} pcgl
        on pcgl.id = mm.ens_id
    left join {{ ref('r_ecl_pledge_group') }} pg
        on pg.id = pcgl.pledge_group_id
) ptf_pledge
where ptf_pledge.rn = 1
