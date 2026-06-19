-- SCD2-история справочника продуктовых сегментов (r_product) из rdmmesh.
-- Источник — текущее состояние, загруженное rdm/load_refdata.py в ecl__stg.rdm__r_product__r_ecl_prdct_sgmnt.
-- strategy=check: новая версия строки, когда изменилась любая колонка; ключ — id (rdmmesh code).
-- invalidate_hard_deletes: пропавший в rdmmesh код закрывается (dbt_valid_to).
{% snapshot snp_rdm__r_product__r_ecl_prdct_sgmnt %}
{{ config(
    target_schema='ecl__snap',
    unique_key='id',
    strategy='check',
    check_cols='all',
    invalidate_hard_deletes=True,
    tags=['rdm']
) }}
select * from {{ source('rdm', 'rdm__r_product__r_ecl_prdct_sgmnt') }}
{% endsnapshot %}
