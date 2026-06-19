-- SCD2-история справочника связи залог→группа (r_pledge) из rdmmesh.
-- Источник — текущее состояние, загруженное rdm/load_refdata.py в ecl__stg.rdm__r_pledge__r_lnk_pledge_to_ecl_group.
-- strategy=check: новая версия строки при изменении любой колонки; ключ — id (rdmmesh code).
-- invalidate_hard_deletes: пропавший в rdmmesh код закрывается (dbt_valid_to).
{% snapshot snp_rdm__r_pledge__r_lnk_pledge_to_ecl_group %}
{{ config(
    target_schema='ecl__snap',
    unique_key='id',
    strategy='check',
    check_cols='all',
    invalidate_hard_deletes=True,
    tags=['rdm']
) }}
select * from {{ source('rdm', 'rdm__r_pledge__r_lnk_pledge_to_ecl_group') }}
{% endsnapshot %}
