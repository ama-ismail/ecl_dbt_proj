-- DoD: нет «потерянных» джойнов с коэффициентами — pd/pd_macro/lgd/ead не должны быть NULL
-- на срез report_dt (должно вернуть 0 строк).
select deal_id, deal_dep_id, pd, pd_macro, lgd, ead
from {{ ref('dm_reserves_chk') }}
where report_dt = {{ report_dt() }}
  and (pd is null or pd_macro is null or lgd is null or ead is null)
