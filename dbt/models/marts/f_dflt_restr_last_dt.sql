-- Последняя дата реструктуризации: банковская (f_bank_restr_dt) + МФО (r_migr_mfo_restr).
with metric_inputs as (
    -- KMF Банк
    select brd.deal_id, brd.deal_dep_id, brd.deal_no, brd.refer_id, brd.metric_val
    from {{ ref('stg_f_bank_restr_dt') }} brd
    union all
    -- МФО KMF
    select
        td.id as deal_id,
        td.dep_id as deal_dep_id,
        ord.code as deal_no,
        mmr.refer_id,
        mmr.restr_dt as metric_val
    from {{ source('ecl_gen', 'r_migr_mfo_restr') }} mmr
    inner join {{ ref('stg_t_dea') }} td on td.refer = mmr.refer_id
    inner join {{ source('ecl__stg', 't_ord') }} ord
        on ord.id = td.id and ord.dep_id = td.dep_id
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    max(mi.metric_val) as metric_val,
    now() as load_dttm
from metric_inputs mi
where mi.metric_val <= {{ report_dt() }}
group by mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id
