-- Последняя дата в дефолте = greatest по 6 триггерам (NPL, реструктуризация, RFM/МСБ,
-- банкротство, мошенничество, суд).
with metric_inputs as (
    select
        lcd.deal_id,
        lcd.deal_dep_id,
        lcd.deal_no,
        lcd.refer_id,
        ddld.metric_val as dflt_dpd_last_dt,
        drld.metric_val as dflt_restr_last_dt,
        mrm.rfm_def_dt  as dflt_rfm_msb_dt,
        cli_bcy.metric_val as dflt_bankruptcy_last_dt,
        frd.metric_val  as dflt_fraud_last_dt,
        cp.metric_val   as dflt_court_last_dt,
        greatest(
            ddld.metric_val, drld.metric_val, mrm.rfm_def_dt,
            cli_bcy.metric_val, frd.metric_val, cp.metric_val
        ) as last_def_dt
    from {{ ref('f_lnk_client_deal') }} lcd
    left join {{ ref('f_dflt_dpd_last_dt') }} ddld
        on ddld.deal_id = lcd.deal_id and ddld.deal_dep_id = lcd.deal_dep_id and ddld.report_dt = {{ report_dt() }}
    left join {{ ref('f_dflt_restr_last_dt') }} drld
        on drld.deal_id = lcd.deal_id and drld.deal_dep_id = lcd.deal_dep_id and drld.report_dt = {{ report_dt() }}
    left join (
        -- одна (последняя) RFM-дата дефолта на клиента <= report_dt:
        -- у клиента бывает несколько строк rfm_def_dt, иначе join множит строки сделки (фанаут)
        select biin, max(rfm_def_dt) as rfm_def_dt
        from {{ source('ecl_gen', 'r_migr_rfm_msb') }}
        where rfm_def_dt <= {{ report_dt() }}
        group by biin
    ) mrm on mrm.biin = lcd.cli_biin
    left join {{ ref('f_dflt_bankruptcy_last_dt') }} cli_bcy
        on cli_bcy.cli_id = lcd.cli_id and cli_bcy.cli_dep_id = lcd.cli_dep_id and cli_bcy.report_dt = {{ report_dt() }}
    left join {{ ref('f_dflt_fraud_last_dt') }} frd
        on frd.deal_id = lcd.deal_id and frd.deal_dep_id = lcd.deal_dep_id and frd.report_dt = {{ report_dt() }}
    left join {{ ref('f_dflt_court_last_dt') }} cp
        on cp.cli_id = lcd.cli_id and cp.cli_dep_id = lcd.cli_dep_id and cp.report_dt = {{ report_dt() }}
    where lcd.report_dt = {{ report_dt() }}
      and (ddld.metric_val is not null or drld.metric_val is not null or mrm.rfm_def_dt is not null
           or cli_bcy.metric_val is not null or frd.metric_val is not null or cp.metric_val is not null)
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.last_def_dt as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','last_def_dt']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
