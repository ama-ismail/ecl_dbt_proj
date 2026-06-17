-- Запись прогона в реестр ecl__audit.run_ledger (вызывается ОРКЕСТРАТОРОМ после dbt run/build).
-- Координаты воспроизведения: версия методики, git-тег/sha (оркестратор знает их из checkout),
-- версия движка, knowledge-time (now) и контрольная сумма резервов на report_dt для сверки.
-- Через psql (а не dbt on-run-end): psql коммитит надёжно; run_query в хуке dbt откатывается.
--
-- Вызов: psql ... -v cmd=run -v tgt=dev -v dt=2025-09-30 -v meth=ifrs9-v1.0 \
--               -v tag=ifrs9-v1.0 -v sha=abc1234 -v dbtv=1.8.9 -f postgres/log_run.sql

insert into ecl__audit.run_ledger
  (command, target_name, report_dt, methodology_version, git_tag, git_sha,
   dbt_version, adapter, pg_version, run_started_at, reserves_rows, reserves_sum)
select
  nullif(:'cmd',''), nullif(:'tgt',''), :'dt'::date, nullif(:'meth',''),
  nullif(:'tag',''), nullif(:'sha',''), nullif(:'dbtv',''), 'postgres',
  version(), now(),
  count(*), coalesce(sum(round(metric_val, 4)), 0)
from ecl__calc.f_reserves_amount
where report_dt = :'dt'::date;
