-- История клиента: встроенная версионность fromdate/todate (snapshot не нужен).
select
    dep_id::int   as dep_id,
    id::bigint    as id,
    fromdate::timestamp as fromdate,
    todate::timestamp   as todate,
    taxcode::varchar(60) as taxcode
from {{ source('ecl__stg', 'g_clihst') }}
