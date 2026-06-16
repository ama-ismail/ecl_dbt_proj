-- Месяцы с DPD>30, срез на report_dt.
select *
from {{ source('ecl__stg', 'f_dpd30plus_month') }}
where {{ where_report_dt() }}
