-- Аллоцированная рыночная стоимость основных залогов (coalesce 0).
with metric_inputs as (
    select
        flcd.deal_id,
        flcd.deal_dep_id,
        flcd.deal_no,
        flcd.refer_id,
        fp.pledge_group_id,
        fp.pg_group_name,
        cast(coalesce(fp.cls_main_pledge_allocated_mrkt_val, 0) as numeric(18,4)) as main_pledge_allocated_mrkt_val
    from {{ ref('f_lnk_client_deal') }} flcd
    left join {{ ref('f_pledge') }} fp
        on fp.dea_id = flcd.deal_id and fp.dea_dep_id = flcd.deal_dep_id
        and fp.report_dt = {{ report_dt() }}
    where flcd.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.main_pledge_allocated_mrkt_val as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','main_pledge_allocated_mrkt_val']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
