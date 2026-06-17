-- Аудит прогонов: run_ledger — по строке на каждый прод-прогон (run/build).
-- Хранит координаты воспроизведения: report_dt, версия методики, git-тег/sha,
-- версии dbt/движка, invocation_id, knowledge-time и контрольную сумму резервов.
-- Пишет прод (роль ecl, через on-run-end хук); ta__ecl_scen читает read-only.
-- Идемпотентно. На поднятой БД — `make scen-setup`.

\connect ecl

CREATE SCHEMA IF NOT EXISTS ecl__audit AUTHORIZATION ecl;
COMMENT ON SCHEMA ecl__audit IS 'Аудит прогонов: run_ledger (координаты воспроизведения)';

CREATE TABLE IF NOT EXISTS ecl__audit.run_ledger (
  run_ledger_id        bigserial primary key,
  logged_at            timestamptz NOT NULL DEFAULT now(),   -- knowledge-time прогона
  command              text,                                 -- run / build
  target_name          text,                                 -- dev(prod) / scen
  report_dt            date,
  methodology_version  text,
  git_tag              text,
  git_sha              text,
  dbt_version          text,
  adapter              text,
  pg_version           text,
  invocation_id        text,
  run_started_at       timestamptz,
  reserves_rows        bigint,
  reserves_sum         numeric(38,4)                         -- контрольная сумма для сверки в допуске
);
COMMENT ON TABLE ecl__audit.run_ledger IS 'По строке на прод-прогон run/build: координаты воспроизведения и сверки';

GRANT USAGE ON SCHEMA ecl__audit TO ta__ecl_scen;
GRANT SELECT ON ALL TABLES IN SCHEMA ecl__audit TO ta__ecl_scen;
ALTER DEFAULT PRIVILEGES FOR ROLE ecl IN SCHEMA ecl__audit GRANT SELECT ON TABLES TO ta__ecl_scen;
