-- Лица, подавшие на внесудебное/судебное банкротство (грань клиента).
{{ config(unique_key=['report_dt','cli_id','cli_dep_id']) }}
with bcy_max_dt as (
    select
        lcd.cli_biin,
        max(extra_bcy."LAST_UPDATE") as extra_bcy_max_dt,
        max(jud_bcy."LAST_UPDATE")   as jud_bcy_max_dt
    from {{ ref('f_lnk_client_deal') }} lcd
    left join {{ source('ecl__stg', 'extrajudicial_bankruptcy') }} extra_bcy
        on extra_bcy."CLIENT_BIIN" = lcd.cli_biin
        and extra_bcy."STATEMENT_STATUS_ID" not in (2, 3)
    left join {{ source('ecl__stg', 'bankruptcy') }} jud_bcy
        on jud_bcy."CLIENT_BIIN" = lcd.cli_biin
    where lcd.report_dt = {{ report_dt() }}
      and (
            (extra_bcy."LAST_UPDATE" is not null and extra_bcy."LAST_UPDATE" <= {{ report_dt() }})
            or (jud_bcy."LAST_UPDATE" is not null and jud_bcy."LAST_UPDATE" <= {{ report_dt() }})
          )
    group by lcd.cli_biin
),
metric_inputs as (
    select
        lcd.cli_id,
        lcd.cli_dep_id,
        case
            when extra_bcy."STATEMENT_STATUS_ID" = 1 then 'Внесудебное: Начата процедура банкротства'
            when extra_bcy."STATEMENT_STATUS_ID" = 4 then 'Внесудебное: Процедура банкротства завершена'
            when extra_bcy."STATEMENT_STATUS_ID" = 5 then 'Внесудебное: Заявление принято в работу'
            when extra_bcy."STATEMENT_STATUS_ID" is null then 'Судебное банкротство'
            else 'Внесудебное банкротство'
        end as bankruptcy_sts,
        greatest(bmd.extra_bcy_max_dt, bmd.jud_bcy_max_dt)::date as metric_val,
        row_number() over (
            partition by lcd.cli_id, lcd.cli_dep_id
            order by greatest(bmd.extra_bcy_max_dt, bmd.jud_bcy_max_dt) desc
        ) as rn
    from bcy_max_dt bmd
    inner join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.cli_biin = bmd.cli_biin and lcd.report_dt = {{ report_dt() }}
    left join {{ source('ecl__stg', 'extrajudicial_bankruptcy') }} extra_bcy
        on extra_bcy."CLIENT_BIIN" = bmd.cli_biin
        and extra_bcy."STATEMENT_STATUS_ID" not in (2, 3)
)
select
    {{ report_dt() }} as report_dt,
    mi.cli_id,
    mi.cli_dep_id,
    mi.metric_val,
    {{ calculated_from('mi', ['cli_id','cli_dep_id','metric_val','rn']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
where mi.rn = 1
