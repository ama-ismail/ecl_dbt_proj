-- Сделки с установленным фактом мошенничества (через параметры t_deaprm).
select
    {{ report_dt() }} as report_dt,
    td.id as deal_id,
    td.dep_id as deal_dep_id,
    ord.code as deal_no,
    td.refer as refer_id,
    max(cast(dprm_rdate.parvalue as date)) as metric_val,
    now() as load_dttm
from {{ source('ecl__stg', 't_deaprm') }} dprm
inner join {{ ref('stg_t_dea') }} td
    on td.dep_id = dprm.dep_id and td.id = dprm.id
inner join {{ source('ecl__stg', 't_ord') }} ord
    on ord.dep_id = td.dep_id and ord.id = td.id
left join {{ source('ecl__stg', 't_deaprm') }} dprm_rdate
    on dprm_rdate.dep_id = dprm.dep_id and dprm_rdate.id = dprm.id
    and dprm_rdate.dea_id = 16778   -- Z_018_RESTRUCT_dt
where td.fromdate::date <= {{ report_dt() }}
  and dprm.dea_id = 16777          -- Z_018_RESTRUCT_CAUSE
  and lower(dprm.lparvalue) like '%мошенничество%'
group by td.id, td.dep_id, ord.code, td.refer
