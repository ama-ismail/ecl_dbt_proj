-- Экспозиция (EAD) по пулам портфеля, дисконтированная по эффективной ставке за ttd/12.
with metric_inputs as (
    select
        f_bucket.deal_id, f_bucket.deal_dep_id, f_bucket.deal_no, f_bucket.refer_id,
        ps.metric_val as product_sgmnt_id,
        ead_ttd.bucket,
        er.prc_rat_eff,
        ead_ttd.metric_val / power((1 + er.prc_rat_eff/100.0), ead_ttd.ttd/12.0) as ead_dscnt_val
    from {{ ref('f_bucket') }} f_bucket
    left join {{ ref('f_prdct_sgmnt') }} ps
        on ps.deal_id = f_bucket.deal_id and ps.deal_dep_id = f_bucket.deal_dep_id and ps.report_dt = {{ report_dt() }}
    left join {{ ref('r_coef_ead_ttd') }} ead_ttd
        on ead_ttd.product_id = ps.metric_val and ead_ttd.bucket = f_bucket.metric_val
        and ead_ttd.estimation_mnth = {{ coef_estimation_mnth('r_coef_ead_ttd') }}
    left join {{ ref('stg_f_eff_rate') }} er
        on er.dea_id = f_bucket.deal_id and er.dep_id = f_bucket.deal_dep_id
    where f_bucket.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    mi.ead_dscnt_val as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','ead_dscnt_val']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
