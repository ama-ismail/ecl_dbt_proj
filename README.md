# ECL / МСФО9 — dbt-аналог расчёта резервов на синтетике

Самодостаточный проект **PostgreSQL 16 + dbt + Airflow (astronomer-cosmos)**, который разворачивается
с нуля, генерирует синтетический кредитный портфель и считает витрину резервов под ожидаемые кредитные
убытки (ECL, МСФО 9) на произвольную отчётную дату, с воспроизводимостью исторических расчётов.

Перенос с продакшн-реализации (Airflow-даги на PostgreSQL) — логика метрик восстановлена строго из
дагов/DDL/линеджа. Допущения и решения — в [`ASSUMPTIONS.md`](ASSUMPTIONS.md). Соответствие
«старый даг → новая dbt-модель» и инструкция «как добавить метрику» — в [`HANDOVER.md`](HANDOVER.md).

## Архитектура (слои)

```
ecl__stg (источники + инварианты данных)          ecl__calc (расчёт)
  g_cli, g_clihst, t_dea, l_dea, t_ord,             marts/ f_*  (метрики кредитного риска,
  l_mortgage, l_mrtdea, t_proc*, ...                  incremental delete+insert по report_dt)
  f_init_ptf, f_eff_rate, f_dpd_*  (срез/дата)      dm_reserves_chk (view, витрина)
  seeds: r_ecl_*, r_lnk_*, r_coef_* (полные сетки)
  gen:   r_coef_indv_reserves, r_migr_*, f_indv_signfcnt_migr
  f_lnk_client_deal (связь клиент↔сделка — инвариант, не специфика домена)
        │  dbt snapshots (SCD2)  ──► ecl__snap.snp_t_dea / snp_l_dea / snp_l_mortgage / snp_l_mrtdea / snp_g_cli
        ▼
  staging/  stg_*  (view, чтение версии «на report_dt»)
        ▼
  marts/    f_*  (incremental, delete+insert по report_dt) ──►  dm_reserves_chk (view)
```

- **staging** (`stg_*`, view) — 1:1 над источниками; для изменяемых измерений читают SCD2-версию,
  актуальную на `report_dt` (макрос `as_of_snapshot`).
- **marts** (`f_*`, incremental `delete+insert`) — все метрики кредитного риска; эквивалент
  партиционирования по `report_dt` (идемпотентная перезапись среза). Сохраняют `calculated_from` (jsonb-самолинедж).
- **dm_reserves_chk** (view) — широкая витрина: LEFT JOIN всех `f_*` на базе `f_lnk_client_deal`.
- **ecl__stg** держит не только источники, но и инварианты данных, общие для prod/scen: справочники
  `r_*` (seeds + генерируемые), `f_indv_signfcnt_migr` и `f_lnk_client_deal` (связь клиент↔сделка —
  не специфика домена). В `ecl__calc` остаются только расчётные `f_*` и витрина.
- Формула: `reserves_pool_coef = pd·pd_macro·lgd·ead`;
  `reserves_amount = round(greatest(balance,0)·coalesce(indv_coef, pool_coef), 4)`.

## Требования
- Docker + Docker Compose. Больше ничего ставить не нужно — Postgres 16, dbt 1.8 и Airflow 2.10
  с Cosmos поднимаются контейнерами.
- Версии зафиксированы: `dbt-core==1.8.9`, `dbt-postgres==1.8.2`, `astronomer-cosmos==1.8.2`,
  Airflow `2.10.5` (см. `airflow/Dockerfile`), `dbt_utils 1.3.0`, `dbt_expectations 0.10.4` (см. `dbt/packages.yml`).

## Развёртывание с нуля (одной последовательностью)

```bash
cd ecl_dbt_project

# 0) (один раз) права на запись смонтированным контейнерам
chmod -R 777 airflow/logs dbt

# 1) собрать образ и поднять стек (Postgres 16 + Airflow + Cosmos + dbt)
docker compose up -d --build
#    Postgres -> localhost:5433 (внутри сети: postgres:5432), Airflow UI -> http://localhost:8081 (admin/admin)

# 2) сгенерировать синтетику (создаёт ecl__stg: источники + gen-источники r_*/f_indv_signfcnt_migr; и seeds r_coef_*)
#    ECL_SCALE=dev (~2k клиентов, быстро) | full (~300k клиентов / ~350k договоров)
docker compose exec -T airflow-scheduler python /opt/airflow/data_gen/generate.py --scale dev

# 3) dbt: пакеты, справочники, SCD2-снапшоты
docker compose exec -T airflow-scheduler bash -c \
  "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt deps && /opt/dbt-venv/bin/dbt seed && /opt/dbt-venv/bin/dbt snapshot"

# 4) расчёт на отчётную дату + тесты
docker compose exec -T airflow-scheduler bash -c \
  "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt build --vars '{report_dt: 2025-08-31}'"
```

`dbt build` прогоняет seeds → snapshots → модели → тесты целиком. Готово: заполнена
`ecl__calc.dm_reserves_chk`, тесты зелёные.

> Хелпер: `make help` (см. `Makefile`) собирает шаги 1–4 в короткие цели (`make up`, `make gen`, `make build DT=2025-08-31`).

## Расчёт на произвольную дату

```bash
docker compose exec -T airflow-scheduler bash -c \
  "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt build --vars '{report_dt: 2025-10-31}'"
```
Дата валидируется в диапазоне `[2025-08-01, today]` (макрос `assert_report_dt`, on-run-start) — как
`resolve_report_dt` оригинала. Синтетика покрывает срезы `2025-08-31, 09-30, 10-31, 11-30`.

## Воспроизведение исторического расчёта (SCD2)

Запуск на прошлую дату берёт состояние источников **на ту дату**, а не «сегодня»:
- приземлённые таблицы (`f_init_ptf`, `f_dpd_*`, …) хранят срез по `report_dt`;
- изменяемые измерения (`t_dea`, `l_mortgage`, …) читаются из dbt-снапшота версией, валидной на `report_dt`
  (`dbt_valid_from <= report_dt < dbt_valid_to`).

Проверка (контрольная сделка меняет стадию/бакет/резерв между датами):
```sql
select report_dt, deal_id, stage, bucket, round(reserves_amount) reserves
from ecl__calc.dm_reserves_chk where deal_id = 10000001 order by report_dt;
-- 2025-08-31: stage 1, bucket 1 ; 2025-09-30: stage 2, bucket 3 ; 2025-10-31: stage 2, bucket 5 ...
```

## Оркестрация через Airflow + Cosmos

DAG **`ecl__0rchestrator`** (`airflow/dags/`): Param `report_dt` → `dbt snapshot` → Cosmos-граф
(`DbtTaskGroup`, ~63 таски: каждая dbt-модель/тест = узел Airflow, **линедж dbt виден в UI**).

```
Airflow UI (http://localhost:8081, admin/admin) → DAG ecl__0rchestrator → Trigger w/ config:
  {"report_dt": "2025-10-31"}
```

## Линедж и документация dbt
```bash
docker compose exec -T airflow-scheduler bash -c \
  "cd /opt/airflow/dbt && /opt/dbt-venv/bin/dbt docs generate --vars '{report_dt: 2025-08-31}'"
# затем dbt docs serve (или открыть target/index.html)
```

## Контроль качества
`dbt test` (схемные тесты + dbt_expectations + сингулярные сверки):
- `accepted_values` стадий (1/2/3) и бакетов (1..7); `not_null`/`unique` по бизнес-ключам;
- `expect_column_values_to_be_between`: PD/LGD ∈ [0,1], `reserves_amount/bal_to0adj ≥ 0`;
- `assert_no_null_coefficients` — нет «потерянных» джойнов с `r_coef_*` (DoD);
- `assert_reserves_reconcile` / `assert_sum_reserves_matches_mart` — сходимость формулы и агрегатов.

## Масштаб и производительность
По умолчанию `--scale dev` (~2k договоров, прогон pipeline ~5 c). Продакшн-масштаб `--scale full`
(~300k клиентов / ~350k договоров): генерация — bulk `COPY` батчами; в dbt — incremental-модели
(только срез `report_dt`), индексы под ключи соединений (`ecl__stg.f_init_ptf` индекс по
`report_dt, dea_id, dep_id`). Ориентир полного прогона на типовой машине — единицы минут на одну дату.

## Структура репозитория
```
ecl_dbt_project/
  docker-compose.yml         Postgres16 + Airflow(LocalExecutor) + Cosmos
  airflow/Dockerfile         образ Airflow + cosmos + dbt(venv)
  airflow/dags/              управляющий Cosmos-DAG
  postgres/initdb/           создание БД airflow + схем ecl__stg/ecl__calc/ecl__snap
  data_gen/generate.py       генератор синтетики (--scale dev|full, фикс. seed)
  dbt/
    dbt_project.yml profiles.yml packages.yml
    macros/                  report_dt, assert_report_dt, calculated_from, coef_estimation_mnth, as_of_snapshot, схема
    seeds/                   r_ecl_*, r_lnk_*, r_coef_* (полные сетки), r_report_dates
    snapshots/               SCD2 snp_*
    models/staging/          stg_* (+ _sources.yml)
    models/marts/            f_* + dm_reserves_chk (+ _marts.yml)
    tests/                   сингулярные сверки
  ASSUMPTIONS.md HANDOVER.md README.md
```
