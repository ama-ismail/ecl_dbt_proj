-- Коэффициенты PD по пулам портфеля (product × branch × bucket × remaining_duration).
with metric_inputs as (
    select
        f_bucket.deal_id, f_bucket.deal_dep_id, f_bucket.deal_no, f_bucket.refer_id,
        ps.metric_val as product_sgmnt_id,
        bs.metric_val as branch_sgmnt_id,
        f_bucket.metric_val as bucket,
        rd4a.metric_val as remaining_duration,
        pd.metric_val as pd_val
    from {{ ref('f_bucket') }} f_bucket
    left join {{ ref('f_rem_duration_4qmin_adj') }} rd4a
        on rd4a.deal_id = f_bucket.deal_id and rd4a.deal_dep_id = f_bucket.deal_dep_id and rd4a.report_dt = {{ report_dt() }}
    left join {{ ref('f_prdct_sgmnt') }} ps
        on ps.deal_id = f_bucket.deal_id and ps.deal_dep_id = f_bucket.deal_dep_id and ps.report_dt = {{ report_dt() }}
    left join {{ ref('f_branch_sgmnt') }} bs
        on bs.deal_id = f_bucket.deal_id and bs.deal_dep_id = f_bucket.deal_dep_id and bs.report_dt = {{ report_dt() }}
    left join {{ ref('r_coef_pd') }} pd
        on pd.product_id = ps.metric_val and pd.branch_id = bs.metric_val
        and pd.bucket = f_bucket.metric_val and pd.remaining_duration = rd4a.metric_val
        and pd.estimation_mnth = {{ coef_estimation_mnth('r_coef_pd') }}
    where f_bucket.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    mi.pd_val as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','pd_val']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
