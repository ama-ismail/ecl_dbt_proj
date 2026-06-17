# Handover: воспроизводимость расчётов резервов (scen-контур) — для следующего AI-агента

Назначение: всё, что нужно, чтобы продолжить работу над фичей **воспроизводимости прошлых
расчётов резервов IFRS9** без перечитывания всей истории. Общий runbook проекта — `AGENT_NOTES.md`;
дизайн версионирования — `docs/versioning.md`; решения по переносу — `ASSUMPTIONS.md`.

## 0. Бизнес-цель и принцип

Аудиторы/регулятор просят воспроизвести прошлый расчёт резервов. Требование — **НЕ бит-в-бит,
а «цифры близкие», в пределах допуска округления (~1%)**. Это сознательно: смена движка
(в корпе Postgres→Spark) заведомо ломает бит-в-бит.

Воспроизводимость стоит на **трёх осях версионирования**:
1. **Данные** — SCD2 источников (`ecl__snap`) + партиции по `report_dt`; справочники (seeds, далее RDM).
2. **Методика** — версия dbt-проекта = git-тег `ifrs9-vX.Y` + реестр эффективных дат.
3. **Результат** — SCD2-история метрик в `ecl__hist` (knowledge-time) для рестейтментов/рекурсии.

Расчёт **всегда на одну `report_dt`** (backfill — цикл по датам).

## 1. Схемы БД (PostgreSQL, БД `ecl`)

| Схема | Содержимое | Пишет |
|---|---|---|
| `ecl__stg` | источники + инварианты: сиды `r_*` (вкл. `r_methodology_versions`), `f_lnk_client_deal`, gen-`r_migr_*`, `f_indv_signfcnt_migr` | генератор/прод |
| `ecl__snap` | SCD2-снапшоты ИСТОЧНИКОВ (`snp_t_dea`…) | прод (`dbt snapshot`, source) |
| `ecl__calc` | живые марты `f_*` + витрина `dm_reserves_chk` (ТЕКУЩИЙ результат) | прод |
| `ecl__hist` | SCD2-история МЕТРИК `snp_f_*` (knowledge-time) | прод (`dbt snapshot`, `tag:metric_history`) |
| `ecl__audit` | `run_ledger` — координаты прогонов | прод (psql, `make log-run`) |
| `ecl__scen` | сценарные расчёты | `ta__ecl_scen` |

## 2. Что реализовано (по компонентам)

**Тумблер prod/scen** (`dbt --target`):
- `dbt/profiles.yml`: target `dev` (прод → `ecl__calc`), `scen` (→ `ecl__scen`, user `ta__ecl_scen`).
- `dbt/macros/schema.sql` `generate_schema_name`: при `target=scen` ВСЕ вычисляемые модели
  (resource_type='model': staging+marts) → `ecl__scen`; сиды/снапшоты/sources НЕ переносятся (read-only).

**Изоляция (учётка)** — `postgres/initdb/02_scen_role.sql` (`make scen-setup`):
- роль `ta__ecl_scen` (пароль `ta__ecl_scen` локально): read-only на `ecl__stg/snap/calc/hist/audit`,
  владеет/пишет только `ecl__scen`. Проверено: запись в `ecl__calc` запрещена.

**SCD2-история метрик** — `postgres/initdb/03_hist_schema.sql` + `dbt/snapshots/snp_metrics.sql`:
- 27 снапшотов ПОВЕРХ живых мартов (соответствуют `dm_reserves_chk`), `strategy=check` по
  `metric_val` (НЕ timestamp — `load_dttm=now()` менялся бы каждый прогон), `target_schema=ecl__hist`,
  `tag=metric_history`, unique_key=суррогат над (report_dt + ключи грани).
- Идемпотентно: повтор без изменений новую версию НЕ создаёт; рестейтмент → обе версии (`dbt_valid_from/to`).
- Запуск: `make snapshot-metrics` (= `dbt snapshot --select tag:metric_history`) ПОСЛЕ мартов.
- Живые `ecl__calc.f_*` и витрина НЕ трогаются → pruning/скорость не страдают.

**Реестр версий методики** — `dbt/seeds/r_methodology_versions.csv` (в `ecl__stg`):
- `version|git_tag|valid_from|valid_to|approval_ref|description`. Резолв:
  `select git_tag from ecl__stg.r_methodology_versions where :report_dt between valid_from and valid_to order by valid_from desc limit 1`.
- Создан реальный annotated git-тег `ifrs9-v1.0` (в gitlab).

**Реестр прогонов** — `postgres/initdb/04_audit.sql` (`ecl__audit.run_ledger`):
- координаты: `report_dt, methodology_version, git_tag, git_sha, dbt/pg versions, run_started_at,
  logged_at (knowledge-time), reserves_rows, reserves_sum (эталон сверки)`.
- Пишет ОРКЕСТРАТОР через psql: `postgres/log_run.sql` + `make log-run CMD/DT/METH/TAG/SHA/DBTV`.
  НЕ через dbt on-run-end (см. подводные камни). scen в прод-леджер не пишет.

**Воспроизведение** — `data_gen/scen_reproduce.py` + DAG `airflow/dags/ecl__scen_orchestrator.py`:
- coarse-grained, под `ta__ecl_scen`. Поток: resolve тег/K/golden → materialize версии →
  seed прошлых срезов `f_indv_signfcnt` as-of K из `ecl__hist` → `dbt run --target scen
  --select staging marts` → reconcile с golden в допуске (exit 1 при расхождении).
- DAG on-demand (schedule=None), params `report_dt/methodology_version/tolerance`. НЕ Cosmos.

**materialize версии (pluggable, `SCEN_MATERIALIZE`)**:
- `project-dir` (КОРП) — иммутабельный образ `ecl-dbt:<tag>` с вшитым проектом (`Dockerfile.methodology`,
  `make build-methodology-image VERSION=...`). Без clone/`/tmp`. Запуск как обычный таск/под против
  ОБЩЕЙ БД. **Это целевой корп-вариант.**
- `local-git` (ЛОКАЛЬНО) — `git clone` тега из `/opt/airflow/repo` (mount `.:/opt/airflow/repo:ro`) в `/tmp`.

## 3. Как запускать

```bash
# первичная настройка ролей/схем на поднятой БД
make scen-setup

# прод: построить марты, затем историю и леджер (координаты)
make build DT=2025-09-30
make snapshot-metrics
make log-run DT=2025-09-30 CMD=build METH=ifrs9-v1.0 TAG=ifrs9-v1.0 SHA=$(git rev-parse --short HEAD)

# воспроизведение (локально, текущий код == v1.0)
docker compose exec airflow-scheduler python /opt/airflow/data_gen/scen_reproduce.py \
  --report-dt 2025-09-30 --project-dir /opt/airflow/dbt

# воспроизведение через ИММУТАБЕЛЬНЫЙ образ (корп-паттерн)
make build-methodology-image VERSION=ifrs9-v1.0
docker run --rm --network ecl_dbt_project_default \
  -e ECL_DB_HOST=postgres -e ECL_DB_PORT=5432 -e ECL_DB_NAME=ecl \
  ecl-dbt:ifrs9-v1.0 --report-dt 2025-09-30 --methodology-version ifrs9-v1.0

# через Airflow UI: DAG ecl__scen_orchestrator -> Trigger w/ config {report_dt, methodology_version, tolerance}
#   (для исторических тегов нужен docker compose up -d — активировать mount репо)
```
Результат сверки (проверено 2025-09-30, ifrs9-v1.0): отклонение ~0.01% ≤ 1% → СОШЛОСЬ.

## 4. Подводные камни (на них уже спотыкались)

1. **dbt on-run-end НЕ коммитит** `run_query` с INSERT (dbt-postgres): хук показывал «INSERT 0 1»,
   но строка откатывалась. → леджер пишет ОРКЕСТРАТОР через psql (`log_run.sql`), не dbt-хук.
2. **dbt-loom + `--project-dir`**: loom ищет `dbt_loom.config.yml` в CWD → запускать dbt с
   `cwd=project_dir` + env `DBT_LOOM_CONFIG_PATH` (учтено в `scen_reproduce.py`).
3. **dbt-loom path абсолютный**: `dbt_loom.config.yml` хранит литеральный `/opt/airflow/dbt/...`
   (loom 0.9.4 не раскрывает env_var в path) → в образе методики проект вшит по тому же пути
   `/opt/airflow/dbt`.
4. **В airflow-контейнере `python` = dbt-venv** (есть psycopg2, НЕТ airflow); airflow-питон отдельный.
   Проверять DAG через `airflow dags list`, не `python -c`.
5. **Устаревшая статистика после инкремента → nested loop → зависание** (см. `AGENT_NOTES` п.12):
   фикс — `+post-hook: analyze {{ this }}` на incremental-мартах (`dbt_project.yml`).
6. **/tmp в корпе проблемный** (read-only поды, egress, governance) → корп-вариант = иммутабельный
   образ (`project-dir`), а не runtime clone в `/tmp`.

## 5. Статус инкрементов

СДЕЛАНО:
1. **Врезка в прод-DAG `ecl__0rchestrator`** — Cosmos рендерит ВСЕ снапшоты в порядке зависимостей
   (source до staging, metric `snp_f_*` после мартов); отдельный `run_snapshot` убран; после графа —
   `log_run_ledger` (`data_gen/log_run.py`, psycopg2). История/леджер копятся автоматически на прод-прогоне.
2. **Backfill-исправление DAG `ecl__backfill`** (`data_gen/backfill.py`): цикл по датам [from..to] по одной,
   `dbt build --target dev` + `log_run` на каждую; `version_policy` `latest`/`pinned`/`effective`
   (pinned/effective материализуют старый код через `materialize_project`). Стратегия check у metric-снапшотов
   сохраняет оригинал, рестейтмент → новая knowledge-версия. Проверен `--dry-run`.

ОСТАЛОСЬ:
3. **Миграция на корп (Spark/Airflow 3.2 multi-team)** — НЕ делать сейчас, но учитывать:
   `dbt-postgres→dbt-spark`; `calculated_from` jsonb → map/json; `delete+insert` → merge/insert_overwrite;
   индексы/ANALYZE не нужны (партиции/stats); SCD2-историю можно заменить нативным time-travel
   Iceberg/Delta; роли Postgres → ACL каталога; git worktree → иммутабельный образ (уже готов).

## 6. Карта файлов (что где)

- Тумблер/схемы: `dbt/profiles.yml`, `dbt/macros/schema.sql`.
- Роли/схемы БД: `postgres/initdb/02_scen_role.sql`, `03_hist_schema.sql`, `04_audit.sql`.
- История метрик: `dbt/snapshots/snp_metrics.sql`.
- Реестр версий: `dbt/seeds/r_methodology_versions.csv`.
- Леджер: `postgres/log_run.sql` (host/make), `data_gen/log_run.py` (в-контейнере/DAG, psycopg2).
- Воспроизведение: `data_gen/scen_reproduce.py`, `airflow/dags/ecl__scen_orchestrator.py`.
- Backfill-исправление: `data_gen/backfill.py`, `airflow/dags/ecl__backfill.py`.
- Прод-DAG (история+леджер): `airflow/dags/ecl__0rchestrator.py` (Cosmos-граф + log_run).
- Иммутабельный артефакт: `Dockerfile.methodology`, `.dockerignore`.
- Хелперы: `Makefile` (scen-setup, scen-run, snapshot-metrics, log-run, build-methodology-image).
- Дизайн: `docs/versioning.md`.

Прочие изменения сессии (контекст): `ecl__test`→`ecl__calc` (переименование); `r_*` и
`f_lnk_client_deal` перенесены в `ecl__stg`; `dm_reserves_chk` собирается ДИНАМИЧЕСКИ из графа dbt
(макрос `dbt/macros/dm_reserves_metrics.sql`, топопорядок); dbt-loom (dbt-Mesh) подключён к домену
`flights` (`dbt/dbt_loom.config.yml`, `dbt/upstream/flights/manifest.json`, `make refresh-upstream`).
