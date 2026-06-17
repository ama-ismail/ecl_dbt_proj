-- Сценарный контур (воспроизведение/what-if): тех.учётка ta__ecl_scen и схема ecl__scen.
-- Идемпотентно. На свежем кластере выполняется автоматически (initdb, после 01_init.sql).
-- На уже поднятой БД применить вручную: `make scen-setup`.
-- ВНИМАНИЕ: пароль ниже — для ЛОКАЛЬНОГО стенда; в корп.среде брать из секрета.

\connect ecl

-- 1) тех.учётка сценарных расчётов (read-only на проде, запись только в ecl__scen)
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ta__ecl_scen') THEN
    CREATE ROLE ta__ecl_scen LOGIN PASSWORD 'ta__ecl_scen';
  END IF;
END $$;

GRANT CONNECT ON DATABASE ecl TO ta__ecl_scen;

-- 2) read-only на источники, снапшоты и прод-результаты
GRANT USAGE ON SCHEMA ecl__stg, ecl__snap, ecl__calc TO ta__ecl_scen;
GRANT SELECT ON ALL TABLES IN SCHEMA ecl__stg, ecl__snap, ecl__calc TO ta__ecl_scen;
-- будущие таблицы (создаёт роль ecl продовым прогоном) тоже видны на чтение
ALTER DEFAULT PRIVILEGES FOR ROLE ecl IN SCHEMA ecl__stg  GRANT SELECT ON TABLES TO ta__ecl_scen;
ALTER DEFAULT PRIVILEGES FOR ROLE ecl IN SCHEMA ecl__snap GRANT SELECT ON TABLES TO ta__ecl_scen;
ALTER DEFAULT PRIVILEGES FOR ROLE ecl IN SCHEMA ecl__calc GRANT SELECT ON TABLES TO ta__ecl_scen;

-- 3) запись ТОЛЬКО в ecl__scen (учётка владеет схемой)
CREATE SCHEMA IF NOT EXISTS ecl__scen AUTHORIZATION ta__ecl_scen;
COMMENT ON SCHEMA ecl__scen IS 'Сценарные расчёты (воспроизведение/what-if), пишет только ta__ecl_scen';
