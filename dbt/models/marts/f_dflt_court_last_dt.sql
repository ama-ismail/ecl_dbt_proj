-- Статусы судебного производства (даты подачи/решения), грань клиента.
{{ config(unique_key=['report_dt','cli_id','cli_dep_id']) }}
with court_dts as (
    select
        rcj.biin as cli_biin,
        max(rcj.filing_claim) as filing_claim,
        max(rcj.filing_date) as filing_dt,
        max(rcj.jr_date) as jr_dt
    from {{ source('ecl__stg', 'd_law_suits') }} rcj
    where (rcj.filing_date <= {{ report_dt() }} or rcj.filing_claim <= {{ report_dt() }})
      and coalesce(rcj.loan_id, '') <> ''
    group by rcj.biin
),
metric_inputs as (
    select distinct
        lcd.cli_id,
        lcd.cli_dep_id,
        coalesce(cd.jr_dt, cd.filing_claim, cd.filing_dt) as max_court_dt
    from court_dts cd
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.cli_biin = cd.cli_biin and lcd.report_dt = {{ report_dt() }}
    where coalesce(cd.jr_dt, cd.filing_claim, cd.filing_dt) <= {{ report_dt() }}
)
select
    {{ report_dt() }} as report_dt,
    mi.cli_id,
    mi.cli_dep_id,
    mi.max_court_dt as metric_val,
    now() as load_dttm
from metric_inputs mi
