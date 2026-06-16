-- Скорректированный баланс с нижней границей 0 (исключает отрицательные резервы).
with metric_inputs as (
    select
        ptf.dea_id  as deal_id,
        ptf.dep_id  as deal_dep_id,
        ptf.doc_no  as deal_no,
        ptf.refer_id,
        ptf.balance,
        case when ptf.balance <= 0 then 0 else ptf.balance end as balance_to0adj
    from {{ ref('stg_f_init_ptf') }} ptf
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.balance_to0adj as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','balance_to0adj']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
