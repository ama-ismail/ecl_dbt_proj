-- Пуловый коэффициент резервирования = pd * pd_macro * lgd * ead.
with metric_inputs as (
    select
        f_pd.deal_id, f_pd.deal_dep_id, f_pd.deal_no, f_pd.refer_id,
        f_pd.metric_val as pd,
        f_pd_macro.metric_val as pd_macro,
        f_lgd.metric_val as lgd,
        f_ead.metric_val as ead
    from {{ ref('f_pd') }} f_pd
    inner join {{ ref('f_pd_macro') }} f_pd_macro
        on f_pd_macro.deal_id = f_pd.deal_id and f_pd_macro.deal_dep_id = f_pd.deal_dep_id and f_pd_macro.report_dt = {{ report_dt() }}
    inner join {{ ref('f_lgd') }} f_lgd
        on f_lgd.deal_id = f_pd.deal_id and f_lgd.deal_dep_id = f_pd.deal_dep_id and f_lgd.report_dt = {{ report_dt() }}
    inner join {{ ref('f_ead') }} f_ead
        on f_ead.deal_id = f_pd.deal_id and f_ead.deal_dep_id = f_pd.deal_dep_id and f_ead.report_dt = {{ report_dt() }}
    where f_pd.report_dt = {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
    mi.pd * mi.pd_macro * mi.lgd * mi.ead as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
