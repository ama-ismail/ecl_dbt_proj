-- Корзины просрочки на отчётную дату (1..7) по days_past_due из f_dpd_dflt_on_report_dt.
with metric_inputs as (
    select
        ptf.dea_id  as deal_id,
        ptf.dep_id  as deal_dep_id,
        ptf.doc_no  as deal_no,
        ptf.refer_id,
        ddrd.days_past_due,
        case
            when ddrd.days_past_due is null or ddrd.days_past_due = 0 then 1
            when ddrd.days_past_due between 1 and 10  then 2
            when ddrd.days_past_due between 11 and 20 then 3
            when ddrd.days_past_due between 21 and 30 then 4
            when ddrd.days_past_due between 31 and 60 then 5
            when ddrd.days_past_due between 61 and 90 then 6
            when ddrd.days_past_due > 90 then 7
        end as dpd_basket
    from {{ ref('stg_f_init_ptf') }} ptf
    left join {{ ref('stg_f_dpd_dflt_on_report_dt') }} ddrd
        on ddrd.deal_id = ptf.dea_id and ddrd.deal_dep_id = ptf.dep_id
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.dpd_basket as metric_val,
    {{ calculated_from('mi', ['report_dt','deal_id','deal_dep_id','deal_no','refer_id','dpd_basket']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
