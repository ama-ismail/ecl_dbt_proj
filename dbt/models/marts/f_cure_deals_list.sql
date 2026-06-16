-- Список оздоровленных сделок на дату (период оздоровления >= порога: ЮЛ/индив 12 мес, ФЛ 6 мес).
with bad_mnths_list as (
    select
        d0ld.deal_id, d0ld.deal_dep_id,
        date_trunc('month', d0ld.metric_val)::date as bad_mnths,
        0 as dflt_ongoing
    from {{ ref('f_dflt_0verall_last_dt') }} d0ld
    left join {{ ref('stg_f_dpd_dflt_on_report_dt') }} ddrd
        on ddrd.deal_id = d0ld.deal_id and ddrd.deal_dep_id = d0ld.deal_dep_id
    where d0ld.report_dt = {{ report_dt() }} and ddrd.deal_no is null
    union all
    select
        d0ld.deal_id, d0ld.deal_dep_id,
        d30mnth.report_month::date as bad_mnths,
        case when d30mnth.min_dpd > 90 then 1 else 0 end as dflt_ongoing
    from {{ ref('f_dflt_0verall_last_dt') }} d0ld
    full join {{ ref('stg_f_dpd30plus_month') }} d30mnth
        on d30mnth.deal_id = d0ld.deal_id and d30mnth.deal_dep_id = d0ld.deal_dep_id
    left join {{ ref('stg_f_dpd_dflt_on_report_dt') }} ddrd
        on ddrd.deal_id = d0ld.deal_id and ddrd.deal_dep_id = d0ld.deal_dep_id
    where d0ld.report_dt = {{ report_dt() }} and ddrd.deal_no is null
      and d30mnth.report_month > date_trunc('month', d0ld.metric_val)
      and d30mnth.report_month < date_trunc('month', {{ report_dt() }})
    union all
    select
        d0ld.deal_id, d0ld.deal_dep_id,
        date_trunc('month', {{ report_dt() }})::date as bad_mnths,
        0 as dflt_ongoing
    from {{ ref('f_dflt_0verall_last_dt') }} d0ld
    left join {{ ref('stg_f_dpd_dflt_on_report_dt') }} ddrd
        on ddrd.deal_id = d0ld.deal_id and ddrd.deal_dep_id = d0ld.deal_dep_id
    where d0ld.report_dt = {{ report_dt() }} and ddrd.deal_no is null
),
potential_cure_deals as (
    select
        bad_mnths_list.deal_id,
        bad_mnths_list.deal_dep_id,
        lcd.deal_no,
        lcd.refer_id,
        bad_mnths_list.bad_mnths,
        case
            when bad_mnths_list.dflt_ongoing = 1 then 1
            else (
                extract(year from age(bad_mnths_list.bad_mnths,
                    lag(bad_mnths_list.bad_mnths) over (
                        partition by bad_mnths_list.deal_id, bad_mnths_list.deal_dep_id
                        order by bad_mnths_list.bad_mnths))) * 12
                + extract(month from age(bad_mnths_list.bad_mnths,
                    lag(bad_mnths_list.bad_mnths) over (
                        partition by bad_mnths_list.deal_id, bad_mnths_list.deal_dep_id
                        order by bad_mnths_list.bad_mnths)))
            )::int
        end as cure_len_mnths,
        g_cli.jurfl,
        case when fia.metric_val is not null then 1 else 0 end as indv_signfcnt
    from bad_mnths_list
    left join {{ ref('f_lnk_client_deal') }} lcd
        on lcd.deal_id = bad_mnths_list.deal_id and lcd.deal_dep_id = bad_mnths_list.deal_dep_id
        and lcd.report_dt = {{ report_dt() }}
    left join {{ ref('stg_g_cli') }} g_cli
        on g_cli.id = lcd.cli_id and g_cli.dep_id = lcd.cli_dep_id
    left join {{ ref('f_indv_signfcnt') }} fia
        on fia.deal_id = bad_mnths_list.deal_id and fia.deal_dep_id = bad_mnths_list.deal_dep_id
        and fia.report_dt = {{ report_dt() }}
),
metric_inputs as (
    select
        pcd.deal_id,
        pcd.deal_dep_id,
        pcd.deal_no,
        pcd.refer_id,
        pcd.cure_len_mnths,
        pcd.bad_mnths as "месяц где обрывается оздоровление или это отчетный месяц",
        pcd.jurfl as "признак ЮЛ",
        pcd.indv_signfcnt as "признак индив существенности",
        row_number() over (
            partition by pcd.deal_id, pcd.deal_dep_id
            order by pcd.cure_len_mnths desc nulls last
        ) as rn
    from potential_cure_deals pcd
    where ((pcd.jurfl = '1' or pcd.indv_signfcnt = 1) and pcd.cure_len_mnths >= 12)
       or ((pcd.jurfl <> '1' and pcd.indv_signfcnt <> 1) and pcd.cure_len_mnths >= 6)
)
select
    {{ report_dt() }} as report_dt,
    mi.deal_id,
    mi.deal_dep_id,
    mi.deal_no,
    mi.refer_id,
    mi.cure_len_mnths as metric_val,
    {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id','cure_len_mnths','rn']) }} as calculated_from,
    now() as load_dttm
from metric_inputs mi
where mi.rn = 1
