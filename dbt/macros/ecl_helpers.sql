{# ----------------------------------------------------------------------------
   report_dt — отчётная дата как литерал даты (из var). Валидируется assert_report_dt.
---------------------------------------------------------------------------- #}
{% macro report_dt() -%}
    cast('{{ var("report_dt") }}' as date)
{%- endmacro %}


{# ----------------------------------------------------------------------------
   Валидация отчётной даты: [report_dt_min, today] — аналог resolve_report_dt оркестратора.
   Вызывается on-run-start.
---------------------------------------------------------------------------- #}
{% macro assert_report_dt() %}
  {% if execute %}
    {% set rd = var('report_dt') %}
    {% set rmin = var('report_dt_min') %}
    {% set check_sql %}
        select
          case when cast('{{ rd }}' as date) < cast('{{ rmin }}' as date)
               then 'Дата {{ rd }} меньше даты запуска Банка ({{ rmin }})'
               when cast('{{ rd }}' as date) > current_date
               then 'Дата {{ rd }} больше текущей (детали портфеля на будущие даты отсутствуют)'
               else 'ok' end as msg
    {% endset %}
    {% set res = run_query(check_sql) %}
    {% set msg = res.columns[0].values()[0] %}
    {% if msg != 'ok' %}
        {{ exceptions.raise_compiler_error("report_dt validation failed: " ~ msg) }}
    {% endif %}
    {{ log("report_dt = " ~ rd ~ " (валидна)", info=True) }}
  {% endif %}
{% endmacro %}


{# ----------------------------------------------------------------------------
   calculated_from — самолинедж строки: jsonb-снимок всех колонок CTE-входа,
   кроме ключей и самой метрики. Воспроизводит jsonb_object_agg оригинальных дагов.
   Параметры:
     alias       — алиас CTE с входами (обычно 'mi')
     exclude     — список колонок-ключей/результата для исключения
---------------------------------------------------------------------------- #}
{% macro calculated_from(alias, exclude) -%}
    (
        select jsonb_object_agg(key, value order by key)
        from jsonb_each(to_jsonb({{ alias }}))
        where key not in (
            {%- for c in exclude -%}
                '{{ c }}'{{ "," if not loop.last }}
            {%- endfor -%}
        )
    )
{%- endmacro %}


{# ----------------------------------------------------------------------------
   Выбор актуальной версии справочника коэффициентов: max(estimation_mnth) <= report_dt.
   (единое правило версионирования — см. ASSUMPTIONS §2/§8)
---------------------------------------------------------------------------- #}
{% macro coef_estimation_mnth(relation_name) -%}
    (select max(estimation_mnth)
       from {{ ref(relation_name) }}
      where estimation_mnth <= {{ report_dt() }})
{%- endmacro %}


{# ----------------------------------------------------------------------------
   incremental_filter — фильтр среза. В инкрементальном прогоне модель считает только
   срез report_dt; delete+insert по unique_key перезаписывает его идемпотентно.
---------------------------------------------------------------------------- #}
{% macro where_report_dt(col='report_dt') -%}
    {{ col }} = {{ report_dt() }}
{%- endmacro %}
