-- Связь клиента со сделками (база витрины). Аналог ecl__f_lnk_client_deal.
-- INNER JOIN к f_init_ptf на report_dt => в витрину попадают только активные на дату сделки.
-- Индексы (post_hook): таблицу читают 13 моделей по 3 разным наборам ключей; без индексов
-- каждый март делает full seq scan 700k строк → «стадо» мартов в DAG валит Postgres (см. AGENT_NOTES).
-- create ... if not exists переживает инкремент; на --full-refresh таблица пересоздаётся и хуки их восстанавливают.
{{ config(
    schema='ecl__stg',
    post_hook=[
      "create index if not exists ix_lcd_deal on {{ this }} (report_dt, deal_id, deal_dep_id)",
      "create index if not exists ix_lcd_cli  on {{ this }} (report_dt, cli_id, cli_dep_id)",
      "create index if not exists ix_lcd_biin on {{ this }} (report_dt, cli_biin)"
    ]
) }}
select
    {{ report_dt() }} as report_dt,
    clh.taxcode       as cli_biin,
    clh.dep_id        as cli_dep_id,
    clh.id            as cli_id,
    dea.dep_id        as deal_dep_id,
    dea.id            as deal_id,
    ord.code          as deal_no,
    dea.refer         as refer_id,
    now()             as load_dttm
from {{ ref('stg_g_clihst') }} clh
inner join {{ ref('stg_t_dea') }} dea
    on dea.cli_id = clh.id and dea.cli_dep_id = clh.dep_id
inner join {{ source('ecl__stg', 't_ord') }} ord
    on ord.id = dea.id and ord.dep_id = dea.dep_id
inner join {{ ref('stg_f_init_ptf') }} fip
    on fip.dea_id = dea.id and fip.dep_id = dea.dep_id
where clh.fromdate <= {{ report_dt() }}
  and clh.todate   >= {{ report_dt() }}
