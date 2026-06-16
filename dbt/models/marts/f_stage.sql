-- Стадии обесценения (1/2/3) = greatest(стадия по сделке, max стадия по клиенту cli_biin).
with stage_by_deals as (
    select
        dpd_bskt.deal_id,
        dpd_bskt.deal_dep_id,
        dpd_bskt.deal_no,
        dpd_bskt.refer_id,
        case
            when cdl.metric_val is null and d0ld.metric_val is not null then 3
            when dpd_bskt.metric_val = 7 then 3
            when indv_signfcnt.metric_val is not null and dpd_bskt.metric_val >= 6 then 3
            when indv_signfcnt.metric_val is not null and dpd_bskt.metric_val = 5 then 2
            when dpd_bskt.metric_val in (5, 6) then 2
            when cp.metric_val > 0.05 and cpm.metric_val / fpd.fpd_lf >= 3 then 2
            when cdl.metric_val is not null and d0ld.metric_val is not null then 1
            when dpd_bskt.metric_val in (1, 2, 3, 4) then 1
            else null
        end as deal_stage
    from {{ ref('f_dpd_basket') }} dpd_bskt
    left join {{ ref('f_indv_signfcnt') }} indv_signfcnt
        on indv_signfcnt.deal_id = dpd_bskt.deal_id and indv_signfcnt.deal_dep_id = dpd_bskt.deal_dep_id
        and indv_signfcnt.report_dt = {{ report_dt() }}
    left join {{ ref('f_dflt_0verall_last_dt') }} d0ld
        on d0ld.deal_id = dpd_bskt.deal_id and d0ld.deal_dep_id = dpd_bskt.deal_dep_id
        and d0ld.report_dt = {{ report_dt() }}
    left join {{ ref('f_cure_deals_list') }} cdl
        on cdl.deal_id = dpd_bskt.deal_id and cdl.deal_dep_id = dpd_bskt.deal_dep_id
        and cdl.report_dt = {{ report_dt() }}
    left join {{ ref('f_rem_duration') }} rd
        on rd.deal_id = dpd_bskt.deal_id and rd.deal_dep_id = dpd_bskt.deal_dep_id
        and rd.report_dt = {{ report_dt() }}
    left join {{ ref('f_prdct_sgmnt') }} ps
        on ps.deal_id = dpd_bskt.deal_id and ps.deal_dep_id = dpd_bskt.deal_dep_id
        and ps.report_dt = {{ report_dt() }}
    left join {{ ref('f_branch_sgmnt') }} bs
        on bs.deal_id = dpd_bskt.deal_id and bs.deal_dep_id = dpd_bskt.deal_dep_id
        and bs.report_dt = {{ report_dt() }}
    left join {{ ref('r_coef_pd') }} cp
        on cp.product_id = ps.metric_val and cp.branch_id = bs.metric_val
        and cp.bucket = dpd_bskt.metric_val and cp.remaining_duration = 4
        and cp.estimation_mnth = {{ coef_estimation_mnth('r_coef_pd') }}
    left join {{ ref('r_coef_pd_macro') }} cpm
        on cpm.product_id = ps.metric_val and cpm.bucket = dpd_bskt.metric_val
        and cpm.remaining_duration = rd.metric_val
        and cpm.estimation_mnth = {{ coef_estimation_mnth('r_coef_pd_macro') }}
    left join {{ source('ecl_gen', 'r_migr_mfo_init_pd') }} fpd
        on fpd.refer_id = dpd_bskt.refer_id and fpd.report_dt = {{ report_dt() }}
    where dpd_bskt.report_dt = {{ report_dt() }}
),
stage_by_cli as (
    select lcd.cli_biin, max(sbd.deal_stage) as cli_stage
    from stage_by_deals sbd
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = sbd.deal_id and lcd.deal_dep_id = sbd.deal_dep_id and lcd.report_dt = {{ report_dt() }}
    group by lcd.cli_biin
),
metric_inputs as (
    select
        sbd.deal_id, sbd.deal_dep_id, sbd.deal_no, sbd.refer_id,
        sbc.cli_stage, sbd.deal_stage,
        greatest(sbc.cli_stage, sbd.deal_stage) as stage
    from stage_by_deals sbd
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = sbd.deal_id and lcd.deal_dep_id = sbd.deal_dep_id and lcd.report_dt = {{ report_dt() }}
    left join stage_by_cli sbc on sbc.cli_biin = lcd.cli_biin
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    mi.stage as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','stage']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
