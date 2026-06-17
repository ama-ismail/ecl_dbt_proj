# AGENT_NOTES — runbook для следующего AI-агента

Назначение: всё, что нужно, чтобы поднять и проверить проект **без перечитывания всей истории**.
Полный контекст архитектуры — `README.md`, решения — `ASSUMPTIONS.md`, соответствие дагам — `HANDOVER.md`.
**Воспроизводимость расчётов (scen-контур, версионирование методики) — `docs/scen_handover.md` + `docs/versioning.md`.**

## Что это
Аналог продакшн ECL/МСФО9 (Airflow-даги на PostgreSQL) → **dbt-проект на синтетике**.
Стек: **Postgres 16 + dbt 1.8 + Airflow 2.10 + astronomer-cosmos**. Всё в Docker.
Исходники для переноса (даги/DDL/линедж/промт) — в родительской папке `../` (`PROMPT_for_ai_agent.md`).

## Статус (последняя проверка 2026-06-13)
Построено и проверено end-to-end. `dbt build` = **PASS=79 / 0 err**. Airflow-DAG run = **success**.
Все критерии DoD выполнены (стадии 1/2/3, бакеты 1–7, нулевые NULL-коэффициенты, сходимость формулы,
SCD2 as-of, идемпотентность). Стек обычно уже поднят (`docker compose ps`).

## Доступы / порты (ВАЖНО — нестандартные)
- Postgres БД-хранилище: **`ecl`** (схемы `ecl__stg` / `ecl__calc` / `ecl__snap` / `ecl__hist` / `ecl__audit` / `ecl__scen`), вторая БД `airflow` (метаданные).
  - с хоста: **`localhost:5433`**, внутри docker-сети: **`postgres:5432`**. Логин/пароль: **`ecl` / `ecl`**.
  - контейнер БД: **`ecl_postgres`**. SSL отключён (`sslmode=disable`).
  - сценарная учётка **`ta__ecl_scen`** (read-only на прод-схемы, write только `ecl__scen`) — заводится `make scen-setup` (initdb `02–04`).
- Airflow UI: **`http://localhost:8081`**, логин **`admin` / `admin`**. Контейнеры: `ecl_airflow_scheduler`, `ecl_airflow_webserver`.
- Порты 5433/8081 выбраны из-за конфликтов 5432/8080 (на машине есть другой Postgres) — см. `docker-compose.yml`.

## Подводные камни (по ним уже спотыкались — не повторять)
1. **dbt вызывать ТОЛЬКО полным путём** `/opt/dbt-venv/bin/dbt` — он в отдельном venv; `bash -lc` теряет PATH
   (используйте `bash -c`, не `-lc`).
2. **Версии:** `dbt-core==1.8.9`, но `dbt-postgres==1.8.2` (ветка 1.8 у postgres-адаптера дошла только до 1.8.2!).
3. **Права на bind-mount:** контейнер uid 50000 не пишет в смонтированные с хоста каталоги →
   нужен `chmod -R 777 airflow/logs dbt` (иначе seeds/target/logs падают с Permission denied).
4. **Образ Airflow:** `docker compose up` иногда пытается пересобрать и ловит флуктуации pip.
   Если образ `ecl-airflow:2.10.5` уже есть — поднимать `docker compose up -d --no-build`.
5. **Cosmos** читает `dbt/target/manifest.json` (LoadMode.DBT_MANIFEST) — manifest должен существовать
   (создаётся любым `dbt run/build/parse`), иначе DAG не отрендерит таски.
6. **WSL2 + DBeaver на Windows:** если `localhost:5433` не коннектит — IP WSL2 (`hostname -I`, был `172.21.28.180`, меняется).
7. **`/dev/shm` у Postgres (full scale):** на больших срезах (напр. `2025-11-30`, ~346k) `f_*`-модели и тяжёлые
   тесты падают с `Database Error ... could not resize shared memory segment to N bytes: No space left on device`.
   Это НЕ диск — parallel workers упираются в дефолтные 64m `/dev/shm`. Фикс: `shm_size: '2gb'` у сервиса
   `postgres` в `docker-compose.yml` + **обязательно пересоздать контейнер** (`docker compose up -d --no-build postgres`,
   `restart` не применит правку; `pgdata` сохраняется). Проверка: `docker inspect ecl_postgres --format '{{.HostConfig.ShmSize}}'` = `2147483648`.
   Альтернатива без пересоздания — отключить параллелизм: `ALTER SYSTEM SET max_parallel_workers_per_gather = 0; select pg_reload_conf();`.
8. **Фанаут по диапазонным join'ам на full scale:** на dev (2300) у клиента всегда ≤1 совпадение, на full бывает >1.
   Был баг в `f_dflt_0verall_last_dt`: join к `r_migr_rfm_msb` по `biin AND rfm_def_dt <= report_dt` множил строки сделки
   (177 дублей → каскад через f_stage/f_bucket/f_pd → `f_reserves_pool_coef` ×64 → провал unique-теста). Исправлено:
   подзапрос `max(rfm_def_dt) group by biin`. **Правило:** любой range/client-level left join в мартах должен
   агрегировать к одной строке на ключ, иначе на full будет фанаут.
9. **Сироты в инкрементальных мартах при смене состава портфеля:** `delete+insert` с
   `unique_key=[report_dt,deal_id,deal_dep_id]` чистит только ключи нового батча, НЕ всю партицию. Если перегенерить
   данные так, что часть сделок выбывает из среза (на full сделки «гаснут» по `sched_end`/`balance<=0`), старые строки
   остаются сиротами в мартах → расхождение `f_lnk_client_deal` vs `f_init_ptf`, NULL-коэффициенты (нет eff_rate на дату).
   Фикс при перегенерации: вычистить партицию вручную перед сборкой —
   `for m in <все f_* марты>; do psql -c "delete from ecl__calc.$m where report_dt='<DT>'"; done`, затем `dbt build`.
   (Долгосрочно — рассмотреть `unique_key='report_dt'` для full-partition overwrite.)
10. **«Стадо» мартов на full валит Postgres из-за отсутствия индексов на `f_lnk_client_deal`:** таблицу (~700k строк)
    читают 13 моделей по 3 наборам ключей, без индексов — каждый март делает full seq scan. В DAG после готовности
    `f_lnk_client_deal` разом стартуют ~6 зависящих мартов, конкурируя за `max_parallel_workers=8` и IO по некэшируемым
    таблицам (`shared_buffers=128MB`, `work_mem=4MB`) → нормальные 4 с превращаются в минуты. Симптом: `f_indv_signfcnt`
    (самый join-тяжёлый, сканит `f_lnk_client_deal` 4×) висел 869 с в DAG, хотя в изоляции = 4 с. **Фикс (сделано):**
    3 индекса в `post_hook` модели `f_lnk_client_deal` — `(report_dt,deal_id,deal_dep_id)`, `(report_dt,cli_id,cli_dep_id)`,
    `(report_dt,cli_biin)` (через `create index if not exists`, переживают инкремент и восстанавливаются на `--full-refresh`).
    После фикса все марты = 10–12 с. Доп.рычаги при нужде: поднять `shared_buffers`/`work_mem` в docker-compose,
    ограничить `max_active_tasks` DAG до 3–4.
11. **DBeaver с ручным commit блокирует `delete+insert` мартов:** инкрементальные марты берут `ROW EXCLUSIVE` на свою
    таблицу. Если в DBeaver (по умолчанию manual-commit) висит незакоммиченная транзакция с DDL/правкой/`LOCK` по той же
    таблице — dbt-таск ждёт лок бесконечно. Симптом: ОДИН таск висит (напр. `f_pd` — 1225 с → killed), пока ВСЕ соседи
    проходят за 10 с; в изоляции этот таск = 0.3 с; в `pg_stat_activity` — idle-сессия DBeaver, чьё состояние сменилось
    ровно в момент убийства. **Профилактика:** перед запуском DAG включить в DBeaver autocommit либо закоммитить/закрыть
    открытые редакторы. (Диагностика: `select pid,state,now()-xact_start,application_name from pg_stat_activity where state like 'idle%';`)
    Связано с п.6 — DBeaver на Windows уже фигурировал как источник проблем.

## Запуск с нуля (если стек не поднят)
```bash
cd /home/daurena2609/projects/ecl_prjct/ecl_dbt_project
chmod -R 777 airflow/logs dbt
docker compose up -d --build            # или --no-build если образ есть
# синтетика (dev ~2k договоров; full ~300k/350k):
docker compose exec -T airflow-scheduler python /opt/airflow/data_gen/generate.py --scale dev
# dbt:
docker compose exec -T airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt deps"
docker compose exec -T airflow-scheduler bash -c "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt build --vars '{report_dt: 2025-08-31}'"
```
Короче — через `make`: `make up && make gen && make deps && make build DT=2025-08-31`. (`make help` — все цели.)

## Расчёт на дату / история
- Любая дата из `[2025-08-01, today]`; синтетика покрывает срезы `2025-08-31, 09-30, 10-31, 11-30`.
  `make build DT=2025-10-31` (валидация даты — макрос `assert_report_dt`, on-run-start).
- SCD2-воспроизводимость: запуск на прошлую дату берёт состояние на ту дату. Контроль:
  ```sql
  select report_dt, deal_id, stage, bucket, round(reserves_amount)
  from ecl__calc.dm_reserves_chk where deal_id=10000001 order by report_dt;  -- меняется по датам
  ```

## Оркестрация
DAG **`ecl__0rchestrator`** (Cosmos, ~93 таски=узлы dbt: source-снапшоты → staging → марты →
metric-снапшоты `ecl__hist` → тесты, затем `log_run_ledger`). Запуск: `make trigger DT=2025-10-31`
или UI → Trigger w/ config `{"report_dt":"2025-10-31"}`. Cosmos сам упорядочивает снапшоты по
зависимостям (отдельного шага снапшота нет).

## Воспроизводимость / сценарные расчёты (scen-контур)
Полный дизайн и runbook — **`docs/scen_handover.md`** + `docs/versioning.md`. Кратко:
- **Тумблер** `dbt --target scen` (vs `dev`=прод): схемы вычисляемых моделей → `ecl__scen` (макрос
  `generate_schema_name`). Учётка `ta__ecl_scen` (read-only на прод, write только `ecl__scen`).
- **Три оси версии:** данные (SCD2 `ecl__snap` + партиции), методика (git-тег + реестр
  `r_methodology_versions`), результат (SCD2-история метрик `ecl__hist.snp_f_*`, snapshot `check` по `metric_val`).
- **Реестр прогонов** `ecl__audit.run_ledger` (координаты + контрольная сумма) — пишет оркестратор
  через psql/psycopg2 (`postgres/log_run.sql`, `data_gen/log_run.py`), НЕ dbt on-run-end (там INSERT не коммитится).
- **DAG'и:** `ecl__scen_orchestrator` (воспроизведение/what-if, `data_gen/scen_reproduce.py`),
  `ecl__backfill` (исправление прода, цикл по датам, `data_gen/backfill.py`).
- **Корп-вариант доставки версии:** иммутабельный образ `ecl-dbt:<tag>` (`Dockerfile.methodology`,
  `make build-methodology-image`) — без runtime git clone / `/tmp`.
- Цели: `make scen-setup` (роли/схемы), `make snapshot-metrics`, `make log-run`, `make scen-run`.
- **Допуск, не бит-в-бит:** сверка scen vs golden в пределах ~1% (проверено 0.01%).

## Быстрая проверка результата
```sql
-- распределение и отсутствие NULL-коэффициентов на дату
select stage, count(*) from ecl__calc.dm_reserves_chk where report_dt='2025-08-31' group by stage order by 1;
select count(*) from ecl__calc.dm_reserves_chk where report_dt='2025-08-31' and (pd is null or lgd is null or ead is null); -- = 0
```

## Калибровка full-генерации (потолки портфеля/резервов)
- Цель: на `full` сумма портфеля ≤ **400 млрд**, сумма резервов ≤ **30 млрд** (факт ~385 / ~27, покрытие ~7%).
- Рычаги в `generate.py` (блок `if scale == "full"`):
  - `sdok_lo/sdok_hi` — величина договоров → линейно задаёт **портфель** (и резервы).
  - `risk_thr` — пороги профилей healthy/light/sicr/npl(/cured) → **покрытие** (резервы/портфель). Меньше рисковых → ниже резервы.
- Пороги индив. значимости **data-driven**: генератор пишет лимит в `ecl__stg.r_signfcnt_limit`
  (`0.625*sdok_hi`: dev=50M, full≈2.1M), `f_indv_signfcnt.sql` читает её вместо литерала 50M.
  `large_exposure=0.75*sdok_hi` — порог мигрированной экспозиции (`fis_migr`). Не хардкодить суммы — масштабировать с `sdok`.
- **При перегенерации full ОБЯЗАТЕЛЬНО:** (1) снапшоты `timestamp/updated_at=load_dttm` не замечают смену `sdok`
  (load_dttm=DIM_EFFECTIVE_DT не меняется) → `drop table ecl__snap.snp_* cascade` перед сборкой;
  (2) `dbt build --full-refresh` (иначе инкремент оставит сирот, см. п.9).
  Поток: `gen full` → drop snap → `dbt build --full-refresh --vars '{report_dt: ...}'`.

## Где что в коде
- **Раскладка по схемам:** `ecl__stg` — источники + инварианты данных: справочники `r_*` (seeds +
  генерируемые `r_migr_*`/`r_coef_indv_reserves`/`r_signfcnt_limit`), `f_indv_signfcnt_migr` и
  `f_lnk_client_deal` (связь клиент↔сделка, не специфика домена). `ecl__calc` — только расчётные `f_*`
  и витрина `dm_reserves_chk`. `ecl__snap` — SCD2-снапшоты. (Конфиг: `seeds.+schema=ecl__stg` в
  `dbt_project.yml`; source-группа `ecl_gen schema: ecl__stg` в `_sources.yml`; `config(schema='ecl__stg')`
  в `f_lnk_client_deal.sql`; gen-DDL пишет в `ecl__stg` в `generate.py`.)
- Генератор: `data_gen/generate.py` (DDL `ecl__stg` источников + gen-`r_*`/`f_indv_signfcnt_migr` + COPY;
  сетки `r_coef_*` → `dbt/seeds/`).
- Метрики: `dbt/models/marts/f_*.sql` (incremental delete+insert) → `ecl__calc`; `f_lnk_client_deal` → `ecl__stg`;
  витрина `dm_reserves_chk.sql` (view).
- Staging «на дату»: `dbt/models/staging/stg_*` + `as_of_snapshot` (макрос). Снапшоты: `dbt/snapshots/`.
- Макросы: `dbt/macros/` (`report_dt`, `assert_report_dt`, `calculated_from`, `coef_estimation_mnth`, `as_of_snapshot`, кастомная схема).
- Тесты: `dbt/models/marts/_marts.yml` + сингулярные `dbt/tests/assert_*.sql`.
- Scen-контур: тумблер `dbt/macros/schema.sql` + `profiles.yml` (target `scen`); роли/схемы
  `postgres/initdb/02_scen_role.sql` (`ta__ecl_scen`/`ecl__scen`), `03_hist_schema.sql` (`ecl__hist`),
  `04_audit.sql` (`ecl__audit.run_ledger`); история метрик `dbt/snapshots/snp_metrics.sql`
  (27 шт., `tag:metric_history`); реестр `dbt/seeds/r_methodology_versions.csv`; воспроизведение
  `data_gen/scen_reproduce.py` + DAG `airflow/dags/ecl__scen_orchestrator.py`; backfill
  `data_gen/backfill.py` + DAG `airflow/dags/ecl__backfill.py`; леджер `postgres/log_run.sql` /
  `data_gen/log_run.py`; иммутабельный образ `Dockerfile.methodology`.
