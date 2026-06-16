-- Пулы сделок по филиальным сегментам (через r_lnk_branch_to_ecl_sgmnt -> r_ecl_branch_sgmnt).
with metric_inputs as (
    select
        flcd.deal_id,
        flcd.deal_dep_id,
        flcd.deal_no,
        flcd.refer_id,
        deal.bal_dep_id,
        branch_lnk.name_ru as branch_name,
        branch_sgmnt.name_ru as branch_sgmnt_name,
        branch_lnk.branch_sgmnt_id
    from {{ ref('f_lnk_client_deal') }} flcd
    inner join {{ ref('stg_t_dea') }} deal
        on deal.id = flcd.deal_id and deal.dep_id = flcd.deal_dep_id
    inner join {{ ref('r_lnk_branch_to_ecl_sgmnt') }} branch_lnk
        on branch_lnk.id = deal.bal_dep_id
        and branch_lnk.valid_from <= {{ report_dt() }} and branch_lnk.valid_to >= {{ report_dt() }}
    inner join {{ ref('r_ecl_branch_sgmnt') }} branch_sgmnt
        on branch_sgmnt.id = branch_lnk.branch_sgmnt_id
        and branch_sgmnt.valid_from <= {{ report_dt() }} and branch_sgmnt.valid_to >= {{ report_dt() }}
    where flcd.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.branch_sgmnt_id as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','branch_sgmnt_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
