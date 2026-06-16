{% snapshot snp_l_mortgage %}
{{ config(target_schema='ecl__snap', unique_key="dep_id || '-' || id",
          strategy='timestamp', updated_at='load_dttm', invalidate_hard_deletes=True) }}
select * from {{ source('ecl__stg', 'l_mortgage') }}
{% endsnapshot %}
