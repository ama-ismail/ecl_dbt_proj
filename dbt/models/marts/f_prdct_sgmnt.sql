-- Пулы сделок по продуктовым сегментам (через r_lnk_prdct_to_ecl_sgmnt -> r_ecl_prdct_sgmnt).
with metric_inputs as (
    select
        flcd.deal_id,
        flcd.deal_dep_id,
        flcd.deal_no,
        flcd.refer_id,
        deal.dcl_id,
        prdct_lnk.name_ru as prdct_name,
        prdct_sgmnt.name_ru as prdct_sgmnt_name,
        prdct_lnk.product_sgmnt_id
    from {{ ref('f_lnk_client_deal') }} flcd
    inner join {{ ref('stg_t_dea') }} deal
        on deal.id = flcd.deal_id and deal.dep_id = flcd.deal_dep_id
    inner join {{ ref('r_lnk_prdct_to_ecl_sgmnt') }} prdct_lnk
        on prdct_lnk.id = deal.dcl_id
        and prdct_lnk.valid_from <= {{ report_dt() }} and prdct_lnk.valid_to >= {{ report_dt() }}
    inner join {{ ref('r_ecl_prdct_sgmnt') }} prdct_sgmnt
        on prdct_sgmnt.id = prdct_lnk.product_sgmnt_id
        and prdct_sgmnt.valid_from <= {{ report_dt() }} and prdct_sgmnt.valid_to >= {{ report_dt() }}
    where flcd.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.product_sgmnt_id as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','product_sgmnt_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
