-- Дата классификации индивидуальной существенности договоров клиента.
-- Рекурсивно учитывает предыдущий срез (self-ref через {{ this }}), миграцию, лимиты и аффилированность.
with
bal_sm as (
    select lcd.cli_biin, sum(ptf.balance) as cli_balance
    from {{ ref('stg_f_init_ptf') }} ptf
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = ptf.dea_id and lcd.deal_dep_id = ptf.dep_id and lcd.report_dt = {{ report_dt() }}
    group by lcd.cli_biin
    -- лимит значимости масштабируется с портфелем (см. r_signfcnt_limit в generate.py)
    having sum(ptf.balance) > (select limit_amount from {{ source('ecl_gen', 'r_signfcnt_limit') }})
),
issue_sm as (
    select distinct lcd.cli_biin
    from {{ ref('stg_t_dea') }} dea
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = dea.id and lcd.deal_dep_id = dea.dep_id and lcd.report_dt = {{ report_dt() }}
    where dea.fromdate::date <= {{ report_dt() }}
      and dea.sdok >= (select limit_amount from {{ source('ecl_gen', 'r_signfcnt_limit') }})
),
affl as (
    select distinct lcd.cli_biin
    from {{ source('ecl__stg', 'g_cliaffbnk') }} gc
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.cli_id = gc.cli_id and lcd.cli_dep_id = gc.cli_dep_id and lcd.report_dt = {{ report_dt() }}
    where gc.fromdate <= {{ report_dt() }}
      and coalesce(gc.todate, DATE '4712-12-31') >= {{ report_dt() }}
),
f_indv_signfcnt_prev as (
    {% if is_incremental() %}
    select distinct lcd.cli_biin, fis.metric_val, fis.calculated_from
    from {{ this }} fis
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = fis.deal_id and lcd.deal_dep_id = fis.deal_dep_id and lcd.report_dt = {{ report_dt() }}
    where fis.report_dt = (select max(report_dt) from {{ this }} where report_dt < {{ report_dt() }})
    {% else %}
    select null::varchar as cli_biin, null::date as metric_val, null::jsonb as calculated_from where false
    {% endif %}
),
f_indv_signfcnt_mgr as (
    select fism.biin
    from {{ source('ecl_gen', 'f_indv_signfcnt_migr') }} fism
    where fism.metric_val <= {{ report_dt() }}
),
reason_indv_signtcnt as (
    select distinct
        coalesce(fisp.cli_biin, fism.biin, bal_sm.cli_biin, issue_sm.cli_biin, affl.cli_biin) as cli_biin
    from f_indv_signfcnt_prev fisp
    full join f_indv_signfcnt_mgr fism on fism.biin = fisp.cli_biin
    full join bal_sm on bal_sm.cli_biin = fisp.cli_biin
    full join issue_sm on issue_sm.cli_biin = fisp.cli_biin
    full join affl on affl.cli_biin = fisp.cli_biin
),
metric_inputs as (
    select
        ris.cli_biin,
        case when bal_sm.cli_biin is not null then 'Превышающий сумму лимита' end as bal_limit_gt_event,
        case when issue_sm.cli_biin is not null then 'Превышающий сумму лимита' end as issue_limit_gt_event,
        case when affl.cli_biin is not null then 'Аффилированный' end as affl_event,
        coalesce(fisp.metric_val, fism.metric_val) as metric_val,
        coalesce(fisp.calculated_from, fism.calculated_from) as calculated_from
    from reason_indv_signtcnt ris
    left join f_indv_signfcnt_prev fisp on fisp.cli_biin = ris.cli_biin
    left join {{ source('ecl_gen', 'f_indv_signfcnt_migr') }} fism on fism.biin = ris.cli_biin
    left join bal_sm on bal_sm.cli_biin = ris.cli_biin
    left join issue_sm on issue_sm.cli_biin = ris.cli_biin
    left join affl on affl.cli_biin = ris.cli_biin
)
select
    {{ report_dt() }} as report_dt,
    lcd.deal_id,
    lcd.deal_dep_id,
    lcd.deal_no,
    lcd.refer_id,
    coalesce(mi.metric_val, {{ report_dt() }}) as metric_val,
    case
        when mi.metric_val is not null then mi.calculated_from
        else {{ calculated_from('mi', ['cli_biin','metric_val','calculated_from']) }}
    end as calculated_from,
    now() as load_dttm
from metric_inputs mi
inner join {{ ref('f_lnk_client_deal') }} lcd
    on lcd.cli_biin = mi.cli_biin and lcd.report_dt = {{ report_dt() }}
