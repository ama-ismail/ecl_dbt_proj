-- Пулы сделок по основным залогам (группа основного залога с учётом продуктового сегмента).
with metric_inputs as (
    select
        flcd.deal_id,
        flcd.deal_dep_id,
        flcd.deal_no,
        flcd.refer_id,
        fp.pledge_group_id,
        fp.pg_group_name,
        ps.metric_val as product_sgmnt_id,
        case
            when ps.metric_val in (4, 5, 6) then 2
            when fp.pledge_group_id = 2 and ps.metric_val not in (4, 5, 6) then 9
            else coalesce(fp.pledge_group_id, 9)
        end as main_pledge_group_id
    from {{ ref('f_lnk_client_deal') }} flcd
    inner join {{ ref('f_prdct_sgmnt') }} ps
        on ps.deal_id = flcd.deal_id and ps.deal_dep_id = flcd.deal_dep_id
        and ps.report_dt = {{ report_dt() }}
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
    mi.main_pledge_group_id as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','main_pledge_group_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
