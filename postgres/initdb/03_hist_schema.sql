-- SCD2-история метрик (knowledge-time): dbt-снапшоты поверх ecl__calc.f_*.
-- Пишет прод (роль ecl); сценарная учётка ta__ecl_scen читает read-only.
-- Идемпотентно. На свежем кластере — авто (initdb после 02_scen_role.sql),
-- на поднятой БД — `make scen-setup` (включает применение этого файла).

\connect ecl

CREATE SCHEMA IF NOT EXISTS ecl__hist AUTHORIZATION ecl;
COMMENT ON SCHEMA ecl__hist IS 'SCD2-история метрик (dbt snapshots поверх ecl__calc.f_*), knowledge-time';

-- read-only для сценарных расчётов (воспроизведение читает as-of историю)
GRANT USAGE ON SCHEMA ecl__hist TO ta__ecl_scen;
GRANT SELECT ON ALL TABLES IN SCHEMA ecl__hist TO ta__ecl_scen;
ALTER DEFAULT PRIVILEGES FOR ROLE ecl IN SCHEMA ecl__hist GRANT SELECT ON TABLES TO ta__ecl_scen;
