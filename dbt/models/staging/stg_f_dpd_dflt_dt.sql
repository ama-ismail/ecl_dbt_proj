-- Дата дефолта по DPD (NPL), срез на report_dt.
select *
from {{ source('ecl__stg', 'f_dpd_dflt_dt') }}
where {{ where_report_dt() }}
