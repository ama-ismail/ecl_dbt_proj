-- Сверка агрегатов: сумма резервов по витрине = сумме по f_reserves_amount на срез (0 строк = ок).
with v as (
    select coalesce(sum(reserves_amount), 0) as s
    from {{ ref('dm_reserves_chk') }} where report_dt = {{ report_dt() }}
),
m as (
    select coalesce(sum(metric_val), 0) as s
    from {{ ref('f_reserves_amount') }} where report_dt = {{ report_dt() }}
)
select v.s as витрина, m.s as марта
from v, m
where round(v.s, 4) <> round(m.s, 4)
