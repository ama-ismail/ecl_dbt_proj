-- Финальный бакет для подбора PD/PDMacro/EAD: Stage3->7; Stage1->свой; иначе max корзина клиента.
with metric_inputs as (
    select
        f_dpd_basket.deal_id,
        f_dpd_basket.deal_dep_id,
        f_dpd_basket.deal_no,
        f_dpd_basket.refer_id,
        f_stage.metric_val as cli_stage,
        max_basket.metric_val as cli_basket,
        f_dpd_basket.metric_val as deal_basket,
        case
            when f_stage.metric_val = 3 then 7
            when f_stage.metric_val = 1 then f_dpd_basket.metric_val
            else max_basket.metric_val
        end as bucket
    from {{ ref('f_dpd_basket') }} f_dpd_basket
    left join {{ ref('f_stage') }} f_stage
        on f_stage.deal_id = f_dpd_basket.deal_id and f_stage.deal_dep_id = f_dpd_basket.deal_dep_id
        and f_stage.report_dt = {{ report_dt() }}
    left join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = f_dpd_basket.deal_id and lcd.deal_dep_id = f_dpd_basket.deal_dep_id
        and lcd.report_dt = {{ report_dt() }}
    left join (
        select lcd.cli_biin, max(f_dpd_basket.metric_val) as metric_val
        from {{ ref('f_dpd_basket') }} f_dpd_basket
        left join {{ ref('f_lnk_client_deal') }} lcd
            on lcd.deal_id = f_dpd_basket.deal_id and lcd.deal_dep_id = f_dpd_basket.deal_dep_id
            and lcd.report_dt = {{ report_dt() }}
        where f_dpd_basket.report_dt = {{ report_dt() }}
        group by lcd.cli_biin
    ) max_basket on max_basket.cli_biin = lcd.cli_biin
    where f_dpd_basket.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, 
    mi.deal_dep_id, 
    mi.deal_no, 
    mi.refer_id,
    mi.bucket as metric_val,
    {{ calculated_from('mi', ['report_dt','deal_id','deal_dep_id','deal_no','refer_id','bucket']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
