-- LGD при реализации залога (дисконтированная стоимость основного залога против баланса).
with metric_inputs as (
    select
        bal.deal_id,
        bal.deal_dep_id,
        bal.deal_no,
        bal.refer_id,
        bal.metric_val as balance_to0adj,
        mpamv.metric_val as main_pledge_allocated_mrkt_val,
        epgq_lqdty.metric_val::numeric(18,4) as pledge_liquidity,
        epgq_dscntprd.metric_val::numeric(18,4) as pledge_discount_period,
        er.prc_rat_eff,
        (mpamv.metric_val * epgq_lqdty.metric_val
            / power((1 + er.prc_rat_eff/100.0), epgq_dscntprd.metric_val))::numeric(18,4) as pledge_dscnt_val
    from {{ ref('f_bal_to0adj') }} bal
    inner join {{ ref('f_main_pledge') }} fmp
        on fmp.deal_id = bal.deal_id and fmp.deal_dep_id = bal.deal_dep_id and fmp.report_dt = {{ report_dt() }}
    left join {{ ref('r_ecl_pledge_group_quality') }} epgq_lqdty
        on epgq_lqdty.pledge_group_id =
            case when fmp.metric_val = 2 then 9 when fmp.metric_val = 8 then 9 else coalesce(fmp.metric_val, 9) end
        and epgq_lqdty.name_ru = 'liquidity'
        and epgq_lqdty.valid_from <= {{ report_dt() }} and epgq_lqdty.valid_to >= {{ report_dt() }}
    left join {{ ref('r_ecl_pledge_group_quality') }} epgq_dscntprd
        on epgq_dscntprd.pledge_group_id =
            case when fmp.metric_val = 2 then 9 when fmp.metric_val = 8 then 9 else coalesce(fmp.metric_val, 9) end
        and epgq_dscntprd.name_ru = 'discount_period'
        and epgq_dscntprd.valid_from <= {{ report_dt() }} and epgq_dscntprd.valid_to >= {{ report_dt() }}
    left join {{ ref('f_main_pledge_allocated_mrkt_val') }} mpamv
        on mpamv.deal_id = bal.deal_id and mpamv.deal_dep_id = bal.deal_dep_id and mpamv.report_dt = {{ report_dt() }}
    left join {{ ref('stg_f_eff_rate') }} er
        on er.dea_id = bal.deal_id and er.dep_id = bal.deal_dep_id
    where bal.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    case
        when mi.balance_to0adj > 0 then
            case when mi.pledge_dscnt_val / mi.balance_to0adj > 1 then 0
                 else (1 - (mi.pledge_dscnt_val / mi.balance_to0adj)) end
        else 1
    end as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
