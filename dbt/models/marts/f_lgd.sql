-- Доля потерь при дефолте (LGD) по пулам портфеля; при месяцах в дефолте > 36 коэф = 100%.
with metric_inputs as (
    select
        lgpr.deal_id, lgpr.deal_dep_id, lgpr.deal_no, lgpr.refer_id,
        fmp.metric_val as pledge_group_id,
        md.metric_val as month_on_default,
        cl.metric_val as coef_lgd,
        epgq_prbrlztn.metric_val as pledge_prob_realization,
        lgpr.metric_val as lgd_given_pledge_realization,
        case
            when ((case when md.metric_val > 36 then 100 else cl.metric_val end) / 100
                  * (1 - epgq_prbrlztn.metric_val)
                  + lgpr.metric_val * epgq_prbrlztn.metric_val) < 0.1
            then 0.1
            else (case when md.metric_val > 36 then 100 else cl.metric_val end) / 100
                 * (1 - epgq_prbrlztn.metric_val)
                 + lgpr.metric_val * epgq_prbrlztn.metric_val
        end as lgd
    from {{ ref('f_lgd_given_pledge_realization') }} lgpr
    inner join {{ ref('f_main_pledge') }} fmp
        on fmp.deal_id = lgpr.deal_id and fmp.deal_dep_id = lgpr.deal_dep_id and fmp.report_dt = {{ report_dt() }}
    left join {{ ref('f_months_in_dflt') }} md
        on md.deal_id = lgpr.deal_id and md.deal_dep_id = lgpr.deal_dep_id and md.report_dt = {{ report_dt() }}
    left join {{ ref('r_ecl_pledge_group_quality') }} epgq_prbrlztn
        on epgq_prbrlztn.pledge_group_id =
            case when fmp.metric_val = 2 then 9 when fmp.metric_val = 8 then 9 else coalesce(fmp.metric_val, 9) end
        and epgq_prbrlztn.name_ru = 'prob_realization'
        and epgq_prbrlztn.valid_from <= {{ report_dt() }} and epgq_prbrlztn.valid_to >= {{ report_dt() }}
    left join {{ ref('r_coef_lgd') }} cl
        on cl.pledge_group_id =
            case when fmp.metric_val = 2 then 9 when fmp.metric_val = 8 then 9 else coalesce(fmp.metric_val, 9) end
        and cl.remaining_duration = md.metric_val
        and cl.estimation_mnth = {{ coef_estimation_mnth('r_coef_lgd') }}
    where lgpr.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    mi.lgd as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','lgd']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
