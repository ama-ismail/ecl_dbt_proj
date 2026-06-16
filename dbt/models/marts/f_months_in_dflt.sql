-- Кол-во месяцев В дефолте (макс по клиенту; 0 если оздоровлена или не было дефолта).
with metric_inputs as (
    select
        lcd.deal_id,
        lcd.deal_dep_id,
        lcd.deal_no,
        lcd.refer_id,
        lcd.cli_biin,
        cdl.metric_val  as "Период оздоровления (в месяцах) по сделке",
        msld.metric_val as "количество месяцев с момента дефолта по сделке",
        case
            when cdl.deal_no is not null then 0
            when msld.deal_no is null then 0
            else msld.metric_val
        end as mnth_on_def
    from {{ ref('f_lnk_client_deal') }} lcd
    left join {{ ref('f_months_since_last_dflt') }} msld
        on msld.deal_id = lcd.deal_id and msld.deal_dep_id = lcd.deal_dep_id and msld.report_dt = {{ report_dt() }}
    left join {{ ref('f_cure_deals_list') }} cdl
        on cdl.deal_id = lcd.deal_id and cdl.deal_dep_id = lcd.deal_dep_id and cdl.report_dt = {{ report_dt() }}
    where lcd.report_dt = {{ report_dt() }}
),
max_mnth_on_def_by_cli as (
    select mi.cli_biin, max(mi.mnth_on_def) as mnth_on_def
    from metric_inputs mi
    group by mi.cli_biin
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mmdc.mnth_on_def as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','mnth_on_def','cli_biin']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
left join max_mnth_on_def_by_cli mmdc on mmdc.cli_biin = mi.cli_biin
