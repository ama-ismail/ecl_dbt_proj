-- Последняя отчётная дата займа с просрочкой NPL+ (дата дефолта по DPD).
with metric_inputs as (
    select
        ddd.deal_id,
        ddd.deal_dep_id,
        ddd.deal_no,
        td.refer as refer_id,
        ddd.dflt_dt,
        ddd.days_past_due,
        ddd.start_dt,
        ddd.close_dt,
        ddd.dpd_calc_dt
    from {{ ref('stg_f_dpd_dflt_dt') }} ddd
    inner join {{ ref('stg_t_dea') }} td
        on td.id = ddd.deal_id and td.dep_id = ddd.deal_dep_id
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.dflt_dt as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','metric_val']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
