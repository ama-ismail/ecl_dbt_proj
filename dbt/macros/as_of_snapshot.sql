{# ----------------------------------------------------------------------------
   as_of_snapshot — выбор версии SCD2-снапшота, актуальной на report_dt.
   Реализует историческую воспроизводимость: staging читает не «сегодняшнюю» строку
   источника, а ту, что была валидна на отчётную дату.
   Использование:  {{ as_of_snapshot(ref('snp_t_dea')) }}
---------------------------------------------------------------------------- #}
{% macro as_of_snapshot(snapshot_relation) -%}
    select * from {{ snapshot_relation }}
    where dbt_valid_from <= {{ report_dt() }}
      and (dbt_valid_to is null or dbt_valid_to > {{ report_dt() }})
{%- endmacro %}
