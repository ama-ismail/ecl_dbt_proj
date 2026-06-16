-- Остаток срока договора по графику (в кварталах), мин 4 / макс 100, округление вверх.
with metric_inputs as (
    select
        {{ report_dt() }} as report_dt,
        fip.dea_id  as deal_id,
        fip.dep_id  as deal_dep_id,
        fip.doc_no  as deal_no,
        fip.refer_id,
        dea.todate::date as deal_schedule_end_date
    from {{ ref('stg_f_init_ptf') }} fip
    left join {{ ref('stg_l_dea') }} dea
        on dea.id = fip.dea_id and dea.dep_id = fip.dep_id
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    case
        when ((extract(year from mi.deal_schedule_end_date)::int - extract(year from mi.report_dt)::int) * 4
            + (extract(quarter from mi.deal_schedule_end_date)::int - extract(quarter from mi.report_dt)::int)) <= 4
            then 4
        when ((extract(year from mi.deal_schedule_end_date)::int - extract(year from mi.report_dt)::int) * 4
            + (extract(quarter from mi.deal_schedule_end_date)::int - extract(quarter from mi.report_dt)::int)) > 100
            then 100
        else
            case
                when mi.report_dt
                    + ((extract(year from mi.deal_schedule_end_date)::int - extract(year from mi.report_dt)::int) * 4
                     + (extract(quarter from mi.deal_schedule_end_date)::int - extract(quarter from mi.report_dt)::int)) * interval '3 months'
                    < mi.deal_schedule_end_date
                    then ((extract(year from mi.deal_schedule_end_date)::int - extract(year from mi.report_dt)::int) * 4
                        + (extract(quarter from mi.deal_schedule_end_date)::int - extract(quarter from mi.report_dt)::int)) + 1
                else ((extract(year from mi.deal_schedule_end_date)::int - extract(year from mi.report_dt)::int) * 4
                    + (extract(quarter from mi.deal_schedule_end_date)::int - extract(quarter from mi.report_dt)::int))
            end
    end as metric_val,
    {{ calculated_from('mi', ['report_dt','deal_id','deal_dep_id','deal_no','refer_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
