-- Сквозная сверка формулы резервов на срез report_dt (должно вернуть 0 строк):
--   reserves_amount = round(bal_to0adj * coalesce(reserves_indv_coef, reserves_pool_coef), 4)
select
    ra.deal_id, ra.deal_dep_id,
    ra.metric_val as reserves_amount,
    round((greatest(bal.metric_val, 0) * coalesce(cir.metric_val, rpc.metric_val))::numeric, 4) as expected
from {{ ref('f_reserves_amount') }} ra
join {{ ref('f_bal_to0adj') }} bal
    on bal.report_dt = ra.report_dt and bal.deal_id = ra.deal_id and bal.deal_dep_id = ra.deal_dep_id
join {{ ref('f_reserves_pool_coef') }} rpc
    on rpc.report_dt = ra.report_dt and rpc.deal_id = ra.deal_id and rpc.deal_dep_id = ra.deal_dep_id
left join {{ source('ecl_gen', 'r_coef_indv_reserves') }} cir
    on cir.report_dt = ra.report_dt and cir.deal_id = ra.deal_id and cir.deal_dep_id = ra.deal_dep_id
    and cir.valid_from <= {{ report_dt() }} and cir.valid_to >= {{ report_dt() }}
where ra.report_dt = {{ report_dt() }}
  and ra.metric_val is distinct from
      round((greatest(bal.metric_val, 0) * coalesce(cir.metric_val, rpc.metric_val))::numeric, 4)
