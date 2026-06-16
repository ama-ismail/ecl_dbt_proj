-- Портфель до классификации, срез на report_dt (партиция -> фильтр по var).
select *
from {{ source('ecl__stg', 'f_init_ptf') }}
where {{ where_report_dt() }}
