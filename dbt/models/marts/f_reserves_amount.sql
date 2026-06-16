-- Сумма резервов = round(bal_to0adj * coalesce(reserves_indv_coef, reserves_pool_coef), 4).
with metric_inputs as (
    select
        bta.deal_id, bta.deal_dep_id, bta.deal_no, bta.refer_id,
        bta.metric_val as balance_to0adj,
        rpc.metric_val as reserves_pool_coef,
        cir.metric_val as reserves_indv_coef
    from {{ ref('f_bal_to0adj') }} bta
    inner join {{ ref('f_reserves_pool_coef') }} rpc
        on rpc.deal_id = bta.deal_id and rpc.deal_dep_id = bta.deal_dep_id and rpc.report_dt = {{ report_dt() }}
    left join {{ source('ecl_gen', 'r_coef_indv_reserves') }} cir
        on cir.deal_id = bta.deal_id and cir.deal_dep_id = bta.deal_dep_id
        and date_trunc('month', cir.report_dt) = date_trunc('month', {{ report_dt() }})
        and cir.valid_from <= {{ report_dt() }} and cir.valid_to >= {{ report_dt() }}
    where bta.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    round((mi.balance_to0adj * coalesce(mi.reserves_indv_coef, mi.reserves_pool_coef))::numeric, 4) as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
