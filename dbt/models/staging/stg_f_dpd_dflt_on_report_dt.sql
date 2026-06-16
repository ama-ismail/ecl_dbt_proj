-- Сделки с просрочкой/дефолтом по DPD на отчётную дату, срез на report_dt.
select *
from {{ source('ecl__stg', 'f_dpd_dflt_on_report_dt') }}
where {{ where_report_dt() }}
