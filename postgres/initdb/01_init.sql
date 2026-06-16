-- Инициализация Postgres 16: отдельная БД для метаданных Airflow + схемы хранилища ECL.
-- Основная БД `ecl` создаётся через POSTGRES_DB; здесь добавляем БД airflow и схемы.

CREATE DATABASE airflow;

\connect ecl

CREATE SCHEMA IF NOT EXISTS ecl__stg;   -- приземлённые источники (граница synthetic source)
CREATE SCHEMA IF NOT EXISTS ecl__calc;  -- метрики f_* + справочники r_* + витрина
CREATE SCHEMA IF NOT EXISTS ecl__snap;  -- dbt snapshots (SCD2)

COMMENT ON SCHEMA ecl__stg  IS 'Сырые/приземлённые источники ECL (синтетика)';
COMMENT ON SCHEMA ecl__calc IS 'Метрики кредитного риска f_*, справочники r_*, витрина dm_reserves_chk';
COMMENT ON SCHEMA ecl__snap IS 'SCD2-снапшоты изменяемых источников (dbt snapshots)';
