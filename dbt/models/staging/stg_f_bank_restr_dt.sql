-- Даты банковских реструктуризаций, срез на report_dt.
select *
from {{ source('ecl__stg', 'f_bank_restr_dt') }}
where {{ where_report_dt() }}
