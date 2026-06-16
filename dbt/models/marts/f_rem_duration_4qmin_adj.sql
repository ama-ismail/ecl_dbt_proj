-- Остаток срока с минимумом 4 квартала: Stage1 или (Stage2 и rem<=4) -> 4, иначе rem.
with metric_inputs as (
    select
        rd.deal_id, rd.deal_dep_id, rd.deal_no, rd.refer_id,
        sb.metric_val as stage,
        rd.metric_val as rem_duration
    from {{ ref('f_rem_duration') }} rd
    inner join {{ ref('f_stage') }} sb
        on sb.deal_id = rd.deal_id and sb.deal_dep_id = rd.deal_dep_id and sb.report_dt = {{ report_dt() }}
    where rd.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    case when mi.stage = 1 or (mi.stage = 2 and mi.rem_duration <= 4) then 4 else mi.rem_duration end as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
