-- Количество месяцев с последнего дефолта (не месяцев В дефолте).
with metric_inputs as (
    select
        dold.report_dt,
        dold.deal_id,
        dold.deal_dep_id,
        dold.deal_no,
        dold.refer_id,
        dold.metric_val as last_def_dt,
        (extract(year from dold.report_dt) * 12 + extract(month from dold.report_dt))
        - (extract(year from dold.metric_val) * 12 + extract(month from dold.metric_val)) as months_since_dflt
    from {{ ref('f_dflt_0verall_last_dt') }} dold
    where dold.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.months_since_dflt as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','months_since_dflt']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
