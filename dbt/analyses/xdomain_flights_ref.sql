-- Демонстрация dbt-Mesh (cross-project ref через dbt-loom).
-- Ссылка на ПУБЛИЧНУЮ модель чужого домена flights. dbt-loom инжектит её узел из
-- upstream-манифеста, и ref() резолвится в реляцию домена flights
-- ("flights"."marts"."daily_flight_stats") — без копирования кода и без dbt Cloud.
--
-- Это analysis (компилируется, но не выполняется через `dbt run`) — поэтому он не
-- требует физического доступа к БД flights и не попадает в продакшн-граф ECL.
select
    flight_date,
    status,
    flight_count
from {{ ref('flights', 'daily_flight_stats') }}
