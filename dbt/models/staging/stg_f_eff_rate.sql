-- Эффективная ставка, срез на report_dt.
select *
from {{ source('ecl__stg', 'f_eff_rate') }}
where {{ where_report_dt() }}
