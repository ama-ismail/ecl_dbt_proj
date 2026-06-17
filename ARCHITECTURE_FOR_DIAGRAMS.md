# ECL / МСФО9 — архитектура проекта (бриф для агента-художника схем)

> **Назначение этого файла.** Это самодостаточное описание архитектуры для другого AI-агента,
> который будет **рисовать архитектурные диаграммы**. Здесь собрано всё: компоненты, их роли,
> принципы работы, потоки данных, граф зависимостей dbt-моделей, топология развёртывания и
> рекомендации по эксплуатации в корпоративной среде (общий Airflow + общий PostgreSQL).
> В конце — раздел **«Что именно нарисовать»** с перечнем требуемых диаграмм и их элементов.
>
> Источники истины в репозитории: `README.md` (архитектура), `ASSUMPTIONS.md` (решения),
> `HANDOVER.md` (маппинг даг→модель), `AGENT_NOTES.md` (runbook). Этот файл их синтезирует.

---

## 0. TL;DR — что это за система

Это **dbt-аналог продакшн-расчёта ожидаемых кредитных убытков (ECL, МСФО 9 / IFRS 9)**.
Оригинал — это ~30 Airflow-дагов, пишущих напрямую в PostgreSQL. Здесь логика метрик кредитного
риска перенесена в **dbt-проект** (модели, тесты, снапшоты), оркеструемый **Airflow через
astronomer-cosmos**, поверх **синтетического** кредитного портфеля, который генерирует Python-скрипт.

Расчёт идёт **на произвольную отчётную дату** `report_dt` с **исторической воспроизводимостью**:
запуск «на прошлую дату» берёт состояние данных на ту дату (партиции по дате + SCD2-снапшоты).

Главный результат — широкая витрина **`ecl__calc.dm_reserves_chk`** с резервами по каждой сделке.
Ключевая формула: `reserves_amount = balance · (pd · pd_macro · lgd · ead)`.

**Технологический стек (версии зафиксированы):**
- PostgreSQL 16
- dbt-core 1.8.9 + dbt-postgres 1.8.2
- Apache Airflow 2.10.5 (LocalExecutor, без Celery/Redis)
- astronomer-cosmos 1.8.2
- dbt-пакеты: dbt_utils 1.3.0, dbt_expectations 0.10.4
- Python-генератор синтетики (psycopg2, bulk `COPY`)
- Всё в Docker / docker-compose

---

## 1. Топология развёртывания (контейнеры, сети, тома, порты)

Один `docker-compose.yml` поднимает 4 сервиса в одной Docker-сети:

| Сервис (контейнер) | Образ | Роль | Порт host→container |
|---|---|---|---|
| `ecl_postgres` | `postgres:16` | Хранилище + метаданные Airflow | `5433 → 5432` |
| `airflow-init` (one-shot) | `ecl-airflow:2.10.5` (свой Dockerfile) | `db migrate`, создание admin, создание connection `ecl_postgres` | — |
| `ecl_airflow_scheduler` | `ecl-airflow:2.10.5` | Планировщик Airflow + точка запуска dbt/генератора | — |
| `ecl_airflow_webserver` | `ecl-airflow:2.10.5` | Airflow UI | `8081 → 8080` |

**Важные детали для схемы:**
- Один контейнер PostgreSQL обслуживает **две базы**: `ecl` (хранилище ECL) и `airflow`
  (метаданные оркестратора). База `airflow` создаётся в `postgres/initdb/01_init.sql`.
- Внутри Docker-сети адрес БД — `postgres:5432`; с хоста — `localhost:5433` (порты 5433/8081
  выбраны нестандартными из-за конфликтов с локальными 5432/8080).
- Airflow работает в режиме **`LocalExecutor`** (таски выполняются процессами на том же хосте,
  без воркеров Celery, без брокера).
- Образ Airflow кастомный: внутри него dbt установлен в **отдельный venv** `/opt/dbt-venv`
  (чтобы изолировать зависимости dbt от зависимостей Airflow), а cosmos и provider-postgres —
  в основное окружение Airflow.
- Контейнеры Airflow работают под `user: "50000:0"`.

**Bind-mounts (тома), общие для всех Airflow-контейнеров:**
```
./airflow/dags  -> /opt/airflow/dags     (DAG-файл)
./airflow/logs  -> /opt/airflow/logs     (логи тасков)
./dbt           -> /opt/airflow/dbt      (dbt-проект; сюда же пишется target/manifest.json)
./data_gen      -> /opt/airflow/data_gen (генератор синтетики)
```
**Именованный том:** `pgdata -> /var/lib/postgresql/data` (данные PostgreSQL переживают пересоздание).

**Конфигурация через ENV (`x-airflow-common`):**
- `AIRFLOW__CORE__EXECUTOR=LocalExecutor`
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://ecl:ecl@postgres:5432/airflow`
- `DBT_PROFILES_DIR=/opt/airflow/dbt`
- `ECL_DB_HOST=postgres`, `ECL_DB_PORT=5432`, `ECL_DB_USER=ecl`, `ECL_DB_PASSWORD=ecl`, `ECL_DB_NAME=ecl`
  — эти переменные читает и `profiles.yml` dbt, и генератор.

---

## 2. Модель данных в PostgreSQL: базы и схемы

База **`ecl`** содержит схемы (создаются в `postgres/initdb/`: `01_init` — stg/calc/snap;
`02_scen_role` — роль `ta__ecl_scen` + `ecl__scen`; `03_hist_schema` — `ecl__hist`; `04_audit` — `ecl__audit`):

| Схема | Содержимое | Кто пишет |
|---|---|---|
| `ecl__stg` | Приземлённые источники (синтетика) + инварианты данных: справочники `r_*` (seeds + gen), `f_indv_signfcnt_migr`, связь `f_lnk_client_deal`, staging-вьюхи `stg_*` | генератор (таблицы/seeds), dbt (вьюхи, `f_lnk_client_deal`) |
| `ecl__calc` | Расчётные метрики `f_*` + витрина `dm_reserves_chk` (текущий результат) | dbt (прод) |
| `ecl__snap` | SCD2-снапшоты изменяемых ИСТОЧНИКОВ `snp_*` | dbt snapshot |
| `ecl__hist` | SCD2-история МЕТРИК `snp_f_*` (knowledge-time) — для воспроизведения/рестейтментов | dbt snapshot (`tag:metric_history`) |
| `ecl__audit` | `run_ledger` — координаты прогонов (версия методики, git, контрольная сумма) | оркестратор (psql/psycopg2) |
| `ecl__scen` | Сценарные расчёты (воспроизведение/what-if) — изолированы от прода | `ta__ecl_scen` (`dbt --target scen`) |

База **`airflow`** — метаданные Apache Airflow (та же инстанция PostgreSQL).

**Воспроизводимость (scen-контур):** три оси версии — данные (`ecl__snap` SCD2 + партиции), методика
(git-тег `ifrs9-vX.Y` + реестр `ecl__stg.r_methodology_versions`), результат (`ecl__hist`). DAG'и:
`ecl__scen_orchestrator` (воспроизведение), `ecl__backfill` (исправление прода). Тумблер `dbt --target
scen`; корп-доставка версии — иммутабельный образ `ecl-dbt:<tag>` (`Dockerfile.methodology`). Сверка в
допуске (~1%), не бит-в-бит. Детали — `docs/versioning.md`, `docs/scen_handover.md`.

---

## 3. Слои dbt (логическая архитектура расчёта)

```
┌─ ИСТОЧНИКИ ────────────────────────────────────────────────────────────────┐
│ ecl__stg.* (синтетика + инварианты, всё в одной схеме)                       │
│  «сырые зеркала»: g_cli, g_clihst, t_dea, l_dea, t_ord, l_mortgage,          │
│  t_proc*, bankruptcy, d_law_suits...   «срезы на дату»: f_init_ptf,          │
│  f_eff_rate, f_dpd_*, f_bank_restr_dt                                        │
│  seeds: справочники-сегменты, полные сетки коэффициентов PD/LGD/EAD          │
│  gen:   r_migr_*, r_coef_indv_reserves, f_indv_signfcnt_migr, r_signfcnt_limit│
│  f_lnk_client_deal (связь клиент↔сделка — инвариант, не специфика домена)    │
└──────────────────────────────────────────────────────────────────────────┘
        │                                                  │
        │ dbt snapshot (SCD2, strategy=timestamp)          │ (seed / внешняя генерация)
        ▼                                                  │
   ecl__snap.snp_t_dea / snp_l_dea / snp_l_mortgage /      │
            snp_l_mrtdea / snp_g_cli                       │
        │                                                  │
        ▼                                                  ▼
┌─ STAGING (view, ecl__stg.stg_*) ───────────────────────────────────────────┐
│ 1:1 типизация над источниками. Для изменяемых измерений читают версию SCD2, │
│ актуальную «на report_dt» (макрос as_of_snapshot). Для срезовых таблиц       │
│ фильтруют report_dt = var('report_dt').                                      │
└──────────────────────────────────────────────────────────────────────────┘
        ▼
┌─ MARTS (incremental delete+insert, ecl__calc.f_*) ─────────────────────────┐
│ ~26 метрик кредитного риска. Партиционирование по report_dt эмулируется     │
│ стратегией delete+insert (идемпотентная перезапись среза на дату).          │
│ Каждая строка несёт jsonb-колонку calculated_from (самолинедж входов).      │
└──────────────────────────────────────────────────────────────────────────┘
        ▼
┌─ ВИТРИНА (view, ecl__calc.dm_reserves_chk) ────────────────────────────────┐
│ Широкая таблица: LEFT JOIN всех f_* на базе f_lnk_client_deal               │
│ по (report_dt, deal_id, deal_dep_id) и (report_dt, cli_id, cli_dep_id).      │
└──────────────────────────────────────────────────────────────────────────┘
```

**Материализации (из `dbt_project.yml`):**
- `staging` → `view`, схема `ecl__stg`
- `marts` → `incremental`, стратегия `delete+insert`, схема `ecl__calc`,
  `unique_key=['report_dt','deal_id','deal_dep_id']`, `on_schema_change=append_new_columns`
- `seeds` → схема `ecl__stg`
- `f_lnk_client_deal` → переопределена на схему `ecl__stg` (`config(schema='ecl__stg')`)
- `snapshots` → схема `ecl__snap`
- `dm_reserves_chk` переопределена как `view`.

---

## 4. Подробно по компонентам

### 4.1 PostgreSQL 16 (`ecl_postgres`)
- Хранит и данные ECL, и метаданные Airflow.
- `shm_size: '2gb'` — увеличенный `/dev/shm` (дефолтные 64 МБ не хватает параллельным
  воркерам Postgres на полном масштабе `full`: ошибка «could not resize shared memory segment»).
- Инициализация (`postgres/initdb/01_init.sql`): создаёт БД `airflow` и схемы `ecl__*` с COMMENT-ами.
- Healthcheck `pg_isready`; остальные сервисы ждут `service_healthy`.

### 4.2 Генератор синтетики (`data_gen/generate.py`)
**Роль:** заменяет реальные источники CBS/ODW/risk. Граница `source` проекта проведена на уровне
**приземления `ecl__stg`** — то есть генератор создаёт ровно те таблицы, которые в проде оставляли
бы после себя load-даги (`ecl__load_*`). Сами load-даги **не переносятся** (см. `ASSUMPTIONS §1`).

**Что делает:**
1. `write_coef_seeds()` — пишет **полные декартовы сетки коэффициентов** в `dbt/seeds/*.csv`:
   - `r_coef_pd`: product(1..6) × branch(1..3) × bucket(1..7) × remaining_duration(4..100)
   - `r_coef_pd_macro`: product × bucket × remaining_duration
   - `r_coef_ead_ttd`: одна строка на (product, bucket) — иначе дубли в `f_ead`
   - `r_coef_lgd`: pledge_group(1..9,999) × remaining_duration(=месяцы в дефолте, 0..120)
   - Все на одной версии `estimation_mnth = 2025-07-01`. Полнота сеток ⇒ **нулевая доля
     NULL-коэффициентов** (это критерий DoD, проверяется тестом).
2. DDL + `COPY`: создаёт и наполняет таблицы `ecl__stg.*` и генерируемые `ecl__calc.*`
   (`r_migr_*`, `r_coef_indv_reserves`, `f_indv_signfcnt_migr`, `r_signfcnt_limit`).
3. Генерирует клиентов, договоры (с **профилями риска**: healthy / light 1-30 dpd /
   sicr 31-90 / npl 91+ / cured), залоги, события дефолта (банкротство, суд, мошенничество,
   RFM/МСБ, реструктуризация) и **срезы по 4 отчётным датам**: `2025-08-31, 09-30, 10-31, 11-30`.
4. Между срезами эволюционируют DPD, балансы (амортизация), стадии — заложены контрольные
   сделки, у которых стадия/бакет/резерв **меняются от даты к дате**.

**Параметры:**
- `--scale dev` (~2 000 клиентов / 2 300 договоров) или `--scale full` (~300 000 / 350 000).
- `--seed` фиксирован (воспроизводимость). Идемпотентно (DROP+CREATE+COPY).
- Калибровка `full`: рычаги `sdok_lo/sdok_hi` (величина портфеля) и `risk_thr`
  (доля рисковых профилей ⇒ покрытие резервами). Пороги значимости **data-driven**:
  генератор пишет лимит в `r_signfcnt_limit`, dbt-модель читает его вместо литерала.

### 4.3 dbt-проект (`dbt/`)
**Профиль (`profiles.yml`):** target `dev`, `type: postgres`, host/port/user/pass/dbname берутся
из ENV (`ECL_DB_*`) — один файл работает и в контейнере (`host=postgres`), и с хоста
(`host=localhost`). `threads: 8`, `sslmode: disable`, дефолтная схема `ecl__calc`.

**Проект (`dbt_project.yml`):**
- `vars.report_dt` (по умолчанию `2025-08-31`) и `vars.report_dt_min` (`2025-08-01`).
- `on-run-start: assert_report_dt()` — **валидация отчётной даты перед каждым прогоном**.
- Материализации по слоям (см. §3).
- Кастомная генерация имён схем (макрос `schema.sql`): имена `ecl__*` берутся дословно,
  без префикса target.schema.

**Макросы (`dbt/macros/`):**
| Макрос | Назначение |
|---|---|
| `report_dt()` | `report_dt` как литерал даты из `var` |
| `assert_report_dt()` | проверка `report_dt ∈ [report_dt_min, today]`, иначе compiler error (аналог `resolve_report_dt` оркестратора) |
| `calculated_from(alias, exclude)` | jsonb-снимок входов строки (самолинедж) через `jsonb_object_agg` |
| `coef_estimation_mnth(rel)` | выбор версии коэффициентов: `max(estimation_mnth) <= report_dt` |
| `where_report_dt(col)` | фильтр среза `col = report_dt` |
| `as_of_snapshot(rel)` | выбор версии SCD2-снапшота, валидной на `report_dt` (`dbt_valid_from <= report_dt < dbt_valid_to`) |
| `generate_schema_name` | дословные имена схем |

**Снапшоты (`dbt/snapshots/`, схема `ecl__snap`):** `snp_t_dea, snp_l_dea, snp_l_mortgage,
snp_l_mrtdea, snp_g_cli`. Стратегия `timestamp` по `updated_at='load_dttm'`, `invalidate_hard_deletes=True`.
Это история для изменяемых измерений, у которых **нет встроенной версионности**.

**Seeds (`dbt/seeds/`):** справочники-сегменты (`r_ecl_*`, `r_lnk_*`) и сетки коэффициентов (`r_coef_*`).
Версионны: сегменты по `valid_from/valid_to`, коэффициенты по `estimation_mnth`.

**Тесты:** схемные (`_marts.yml`, `_sources.yml`) — `accepted_values` стадий (1/2/3) и
бакетов (1..7), `not_null`/`unique` по бизнес-ключам, `dbt_expectations` (PD/LGD ∈ [0,1],
суммы ≥ 0) + **сингулярные сверки** (`dbt/tests/`):
- `assert_no_null_coefficients` — нет NULL в pd/pd_macro/lgd/ead (целостность джойнов).
- `assert_reserves_reconcile` — построчная сходимость формулы резервов.
- `assert_sum_reserves_matches_mart` — сходимость агрегатов.

### 4.4 Оркестрация: Airflow + Cosmos (`airflow/dags/ecl__0rchestrator.py`)
DAG-id **`ecl__0rchestrator`**, `schedule=None` (запуск ручной/по триггеру), `catchup=False`.

**Параметр:** `report_dt` (Airflow `Param`, type date, дефолт — вчера). Прокидывается во все
dbt-команды как `--vars '{report_dt: ...}'`.

**Структура DAG:**
```
start_pipeline ─► dbt_snapshot ─► [ DbtTaskGroup "dbt_ecl" ] ─► end_pipeline
   (Empty)        (BashOperator:        (Cosmos: ~63 таски =          (Empty)
                   dbt snapshot)         каждый dbt-узел модель/тест)
```
- **Шаг 1** `dbt_snapshot` (`BashOperator`) — фиксирует новый срез изменяемых источников (SCD2).
- **Шаг 2** `DbtTaskGroup` (Cosmos) — **разворачивает весь граф dbt в граф тасков Airflow**:
  каждая модель/тест/seed = отдельная таска, поэтому **линедж dbt виден прямо в Airflow UI**.
  - `ExecutionMode.LOCAL` (dbt запускается локально через `/opt/dbt-venv/bin/dbt`).
  - `LoadMode.DBT_MANIFEST` — Cosmos читает **готовый `dbt/target/manifest.json`** при парсинге
    DAG (не вызывает `dbt ls`). ⇒ manifest должен существовать (создаётся любым `dbt run/build/parse`).
  - `TestBehavior.AFTER_ALL` — тесты после всех моделей.
  - Профиль берётся из готового `profiles.yml` (env-параметризован).

**Cosmos** — это «мост» Airflow↔dbt: он превращает dbt-проект в нативный Airflow TaskGroup,
сохраняя зависимости ref()/source() как зависимости тасков.

### 4.5 Makefile — обёртка
Цели: `up` (поднять стек), `gen` (синтетика), `deps/seed/snapshot`, `build` (полный прогон на `DT`),
`run/test/docs`, `trigger` (запуск Airflow-DAG на `DT`), `psql`, `clean`. Все dbt-команды идут через
`docker compose exec airflow-scheduler` полным путём `/opt/dbt-venv/bin/dbt`.

---

## 5. Сквозной поток данных (end-to-end)

```
[1] generate.py  ──COPY──►  ecl__stg.* (источники + срезы + gen r_migr_*/r_coef_indv_*/f_indv_signfcnt_migr)
                 ──CSV───►  dbt/seeds/r_coef_*.csv
[2] dbt deps     ──►  устанавливает dbt_utils, dbt_expectations
[3] dbt seed     ──►  ecl__stg.r_* (справочники, сетки коэффициентов)
[4] dbt snapshot ──►  ecl__snap.snp_* (SCD2 фиксация изменяемых измерений)
[5] dbt run      ──►  ecl__stg.stg_* (views) + ecl__stg.f_lnk_client_deal ─► ecl__calc.f_* (incremental) ─► dm_reserves_chk (view)
[6] dbt test     ──►  схемные + сингулярные проверки
        ▲
        └── всё на конкретную report_dt (validated on-run-start)
```
`dbt build` = шаги 3→6 одной командой. В Airflow: `dbt_snapshot` (шаг 4) + Cosmos-граф (шаги 3,5,6).

---

## 6. Граф зависимостей dbt-моделей (для диаграммы линеджа)

Базовая модель — **`f_lnk_client_deal`** (связь клиент↔сделка, `INNER JOIN` к `f_init_ptf`
на дату ⇒ только активные на дату сделки). От неё зависит почти всё. Логические «ярусы»
(восстановлены из кода моделей и формулы; стрелка = «зависит от»):

**Ярус 0 — база:**
- `f_lnk_client_deal` ← `stg_g_clihst`, `stg_t_dea`, `source(t_ord)`, `stg_f_init_ptf`

**Ярус 1 — атрибуты сделки/клиента (зависят от `f_lnk_client_deal`, staging, seeds, gen-источников):**
- `f_bal_to0adj`, `f_rem_duration`, `f_rem_duration_4qmin_adj`
- `f_dpd_basket`, `f_prdct_sgmnt`, `f_branch_sgmnt`
- `f_pledge` → `f_main_pledge` → `f_main_pledge_allocated_mrkt_val`
- `f_dflt_dpd_last_dt`, `f_dflt_restr_last_dt`, `f_dflt_fraud_last_dt`
- `f_dflt_bankruptcy_last_dt` (грань **клиента**), `f_dflt_court_last_dt` (грань **клиента**)
- `f_cure_deals_list`, `f_months_since_last_dflt`, `f_months_in_dflt`
- `f_lgd_given_pledge_realization`
- `f_indv_signfcnt` — **рекурсивная**: в инкрементальном прогоне читает себя (`{{ this }}`)
  на предыдущем срезе (`max(report_dt) < report_dt`)

**Ярус 2 — агрегаты дефолта и стадия:**
- `f_dflt_0verall_last_dt` ← `greatest()` по 6 триггерам:
  `f_dflt_dpd_last_dt`, `f_dflt_restr_last_dt`, `r_migr_rfm_msb`(агрег. max по biin),
  `f_dflt_bankruptcy_last_dt`, `f_dflt_fraud_last_dt`, `f_dflt_court_last_dt`
- `f_stage` ← `f_dpd_basket`, `f_indv_signfcnt`, `f_dflt_0verall_last_dt`, `f_cure_deals_list`,
  `f_rem_duration`, `f_prdct_sgmnt`, `f_branch_sgmnt`, `r_coef_pd`, `r_coef_pd_macro`,
  `r_migr_mfo_init_pd`. Правило: `stage = greatest(стадия по сделке, max стадия по клиенту)`.

**Ярус 3 — бакет:**
- `f_bucket` ← `f_stage`, `f_dpd_basket` (Stage3→7; Stage1→своя корзина; иначе max корзина клиента)

**Ярус 4 — коэффициенты риска (зависят от `f_bucket`, сегментов, rem_duration, сеток):**
- `f_pd` ← `f_bucket`, `f_rem_duration_4qmin_adj`, `f_prdct_sgmnt`, `f_branch_sgmnt`, `r_coef_pd`
- `f_pd_macro` ← `f_bucket`, `f_rem_duration_4qmin_adj`, `f_prdct_sgmnt`, `r_coef_pd_macro`
- `f_ead` ← `f_bucket`, `f_prdct_sgmnt`, `r_coef_ead_ttd`
- `f_lgd` ← `f_main_pledge`, `f_months_in_dflt`, `r_coef_lgd` (LGD=100% при month_on_default>36)

**Ярус 5 — пуловый коэффициент:**
- `f_reserves_pool_coef` = `pd · pd_macro · lgd · ead`  ← `f_pd`, `f_pd_macro`, `f_lgd`, `f_ead`

**Ярус 6 — сумма резервов:**
- `f_reserves_amount` = `round(bal_to0adj · coalesce(reserves_indv_coef, reserves_pool_coef), 4)`
  ← `f_bal_to0adj`, `f_reserves_pool_coef`, `source(r_coef_indv_reserves)`

**Финал — витрина:**
- `dm_reserves_chk` (view) ← `f_lnk_client_deal` LEFT JOIN всех `f_*`
  (25 deal-метрик по (report_dt, deal_id, deal_dep_id) + 2 клиентских по (report_dt, cli_id, cli_dep_id))

> Примечание для художника: разбиение по ярусам — логическое (по бизнес-смыслу и формуле).
> Точные рёбра яруса 0/1/2 подтверждены прочтением кода `f_lnk_client_deal`, `f_stage`,
> `f_pd`, `f_dflt_0verall_last_dt`, `f_reserves_amount`, `f_indv_signfcnt`, `dm_reserves_chk`.
> Рёбра ярусов 1/4 для непрочитанных моделей выведены из формулы и `HANDOVER.md` (маппинг даг→модель).

---

## 7. Версионирование и историческая воспроизводимость (важный аспект для схемы)

Воспроизводимость прошлого обеспечивается **двумя независимыми механизмами**:

1. **Партиционирование по `report_dt`** для приземлённых/расчётных таблиц (`f_init_ptf`, `f_dpd_*`,
   `f_eff_rate`, ...): на каждую дату хранится свой срез. Запуск на прошлую дату берёт срез той даты.
   В dbt это эмулируется incremental-моделью со стратегией `delete+insert` по `report_dt`
   (идемпотентная перезапись «партиции»).

2. **SCD2-снапшоты** (`ecl__snap.snp_*`) для изменяемых измерений без своей истории
   (`t_dea, l_dea, l_mortgage, l_mrtdea, g_cli`). Staging-вьюхи берут версию, валидную на
   `report_dt`, через `as_of_snapshot` (`dbt_valid_from <= report_dt < dbt_valid_to`).

**Версионность справочников:**
- `g_clihst` — встроенные `fromdate/todate`.
- `r_ecl_*`, `r_lnk_*` — `valid_from/valid_to` (расширены до `2020-01-01`, чтобы покрыть ранние даты).
- `r_coef_*` — `estimation_mnth`; правило выбора версии единое: `max(estimation_mnth) <= report_dt`.

**Граница даты:** `report_dt ∈ [2025-08-01, today]` (проверяется и в Airflow `Param`,
и макросом `assert_report_dt` on-run-start).

---

## 8. Бизнес-формула ECL (содержательное ядро)

```
reserves_pool_coef = pd · pd_macro · lgd · ead
reserves_amount    = round( greatest(balance,0) · coalesce(reserves_indv_coef, reserves_pool_coef), 4 )
```
- **Стадии (1/2/3):** `greatest(стадия по сделке, max стадия по клиенту)`. Stage 3 — дефолт /
  индив.существенность+корзина≥6 / корзина 7; Stage 2 — SICR (корзины 5–6 или PD-условие); иначе Stage 1.
- **Бакеты (1..7):** Stage3→7; Stage1→своя корзина; иначе max корзина клиента.
- **Залог:** основной залог = `row_number() over (... order by pledge_priority)=1`, только статус
  процесса «Принят к учету»; группировка зависит от продуктового сегмента.
- **LGD:** при `month_on_default > 36` коэффициент LGD = 100%.
- **`indv_coef`** (индивидуальные резервы) при наличии перекрывает пуловый коэффициент.

**Самолинедж `calculated_from`:** каждая `f_*` несёт jsonb-колонку со снимком своих входов
(через макрос `calculated_from`). Это даёт построчную трассировку **в дополнение** к штатному
dbt-линеджу (ref/source), видимому в `dbt docs` и Airflow UI через Cosmos.

---

## 9. Эксплуатация в корпоративной среде (общий Airflow + общий PostgreSQL)

Текущий проект самодостаточен (свой Postgres и свой Airflow в Docker). В корпоративной среде, где
**Airflow и PostgreSQL — общие на много команд**, разворачивать docker-compose целиком не нужно —
переносятся только **dbt-проект + DAG**, а инфраструктура берётся общая. Ключевые изменения:

### 9.1 Общий PostgreSQL
- **Изоляция пространства имён.** Схемы `ecl__stg / ecl__calc / ecl__snap` уникальны, но в общем
  кластере лучше либо выделить **отдельную БД** под команду, либо **префиксовать схемы** именем
  команды/домена (например `riskecl__stg`). Имена схем задаются макросом `generate_schema_name`
  и параметрами `+schema` в `dbt_project.yml` — менять там.
- **Сервисная учётка вместо `ecl/ecl`.** Завести технического пользователя с **минимальными
  правами**: `USAGE`/`CREATE` на свои схемы, `SELECT` на источники, `INSERT/DELETE` на свои `f_*`
  и `ecl__snap`. Никаких хардкод-паролей — креды через ENV/секрет-менеджер (см. 9.3).
- **Параллелизм и нагрузка.** `threads` в `profiles.yml` (сейчас 8) согласовать с DBA, чтобы
  не выедать пул соединений общего кластера. Рассмотреть отдельный пул/ресурсную группу.
- **`shm_size`/parallel workers.** В управляемом/общем Postgres менять `/dev/shm` нельзя —
  вместо этого тюнить серверные параметры (`work_mem`, `max_parallel_workers_per_gather`) или
  на тяжёлых full-срезах отключать параллелизм для сессии.
- **`sslmode`.** Сейчас `disable`; в корпоративе обычно `require`/`verify-full` — поправить в
  `profiles.yml` (значение тоже выносить в ENV).
- **Права на запись снапшотам.** `ecl__snap` должна быть доступна на запись сервисной учётке —
  снапшоты создают и обновляют таблицы.

### 9.2 Общий Airflow
- **dbt + Cosmos на воркерах.** На общих воркерах должны быть установлены dbt (в изолированном
  venv) и `astronomer-cosmos` нужной версии; `dbt_executable_path` указать на этот venv.
  В Celery/Kubernetes-Executor это требует образа воркера с dbt (а не локального `/opt/dbt-venv`).
- **`ExecutionMode`.** Сейчас `LOCAL`. В общем Airflow часто предпочтительнее
  `ExecutionMode.KUBERNETES`/`DOCKER`/`VIRTUALENV` — чтобы dbt-зависимости команды не конфликтовали
  с общим окружением. Это меняется в `ExecutionConfig`.
- **`manifest.json`.** При `LoadMode.DBT_MANIFEST` парсинг DAG требует готовый `target/manifest.json`.
  В общем Airflow его нужно класть в артефакт/volume при деплое (генерировать в CI: `dbt parse`),
  иначе DAG не отрендерит таски. Альтернатива — `LoadMode.DBT_LS` (медленнее, требует dbt при парсинге).
- **Уникальность DAG-id и тегов.** `ecl__0rchestrator` должен не конфликтовать с чужими DAG;
  имя/owner/теги привести к корпоративному неймингу.
- **Connections и Variables.** Подключение к БД оформить как **Airflow Connection** (как делает
  `airflow-init`: `airflow connections add ecl_postgres ...`) и/или прокинуть в dbt-профиль через
  ENV из секрет-бэкенда. Не хранить пароли в репозитории.
- **Concurrency / Pools.** Cosmos разворачивает ~63 таски; на общем кластере ограничить
  `max_active_tasks`, повесить отдельный Airflow **Pool**, чтобы один прогон не занимал слоты соседей.
- **RBAC / расписание.** Доступ к DAG по ролям команды; `schedule` при необходимости из `None`
  перевести в cron, согласованный с окном нагрузки общего кластера.
- **Логи.** Bind-mount `./airflow/logs` заменить на корпоративный backend логов (S3/GCS/ELK).

### 9.3 Конфигурация/секреты
- Всё подключение уже параметризовано через ENV (`ECL_DB_HOST/PORT/USER/PASSWORD/NAME`,
  `DBT_PROFILES_DIR`) — это и есть точка интеграции с корпоративным секрет-менеджером
  (Vault / AWS Secrets Manager / Airflow Secrets Backend). Файл-пример: `config.env.example`.

### 9.4 Что остаётся неизменным
- Сам dbt-проект (модели/макросы/тесты/снапшоты), генератор синтетики (для prod заменяется
  реальными load-процессами до границы `ecl__stg`), бизнес-логика метрик и формула резервов.

---

## 10. Что именно нарисовать (задание художнику схем)

Рекомендуемый набор диаграмм:

1. **Диаграмма развёртывания (deployment).**
   Контейнеры `ecl_postgres`, `ecl_airflow_scheduler`, `ecl_airflow_webserver`, `airflow-init`
   в одной Docker-сети; порты `5433→5432`, `8081→8080`; том `pgdata`; bind-mounts
   (`dags`, `logs`, `dbt`, `data_gen`); две БД внутри Postgres (`ecl`, `airflow`).
   Показать `LocalExecutor` и dbt-venv внутри образа Airflow.

2. **Диаграмма схем БД.**
   База `ecl` → схемы `ecl__stg` (источники + `stg_*`), `ecl__calc` (`r_*`, `f_*`, витрина),
   `ecl__snap` (`snp_*`). Кто пишет в каждую (генератор / dbt seed / dbt snapshot / dbt run).
   Отдельно база `airflow` (метаданные).

3. **Слоистая архитектура dbt (layered / medallion-подобная).**
   Источники → snapshots(SCD2) → staging(view) → marts(incremental) → витрина(view).
   Показать макросы `as_of_snapshot` (на стрелке snapshot→staging) и `delete+insert` (на marts).

4. **DAG зависимостей dbt-моделей (lineage).**
   Ярусы 0→6 из §6, базовая нода `f_lnk_client_deal`, схождение в `f_reserves_pool_coef` →
   `f_reserves_amount` → `dm_reserves_chk`. Подсветить рекурсивную `f_indv_signfcnt` (self-loop).

5. **Оркестрация Airflow + Cosmos.**
   `start → dbt_snapshot → DbtTaskGroup(dbt_ecl, ~63 таски) → end`; `Param report_dt`;
   `LoadMode.DBT_MANIFEST`, `TestBehavior.AFTER_ALL`, `ExecutionMode.LOCAL`.
   Показать, что Cosmos читает `manifest.json` и разворачивает граф dbt в таски Airflow.

6. **Sequence / end-to-end поток данных (§5).**
   generate.py → seeds/snapshot/run/test → витрина; ось `report_dt` (валидация on-run-start).

7. **Историческая воспроизводимость (§7).**
   Два механизма «as-of»: партиции по `report_dt` (delete+insert) и SCD2-снапшоты
   (`dbt_valid_from/to`). Можно показать одну сделку с меняющимися stage/bucket по датам.

8. **Опционально — целевая корпоративная топология (§9).**
   Общий Airflow (внешние воркеры с dbt/Cosmos) + общий PostgreSQL (выделенная БД/схемы команды,
   сервисная учётка, секрет-бэкенд), без локального docker-compose.

**Палитра/группировка для согласованности:** источники (`ecl__stg`, gen, seeds) — один цвет;
snapshots — второй; staging — третий; marts `f_*` — четвёртый; витрина — акцентный;
оркестрация (Airflow/Cosmos) — отдельный цвет.

---

## 11. Переиспользовать визуальный язык существующего lineage-артефакта

В корне `../` (рядом с проектом) уже есть готовый интерактивный артефакт от Claude design —
**`ECL Data Lineage.html` + `lineage-app.js` + `lineage-data.js`**. Это одностраничная
визуализация табличного линеджа: тёмная тема, карточки-узлы, лёгенда-фильтр по категориям,
поиск, pan/zoom, подсветка предков/потомков и отдельных рёбер. **Все новые схемы должны
выглядеть как единый набор с ним** — переиспользуй ту же палитру, тот же стиль карточек и тот же
паттерн взаимодействия, а не изобретай новый язык.

### 11.1 Формат данных (вход Claude design)
Движок читает `window.LINEAGE = { nodes: [...], edges: [...] }`:
- **node:** `{ id, label, cat, schema, comment, dag }` — `id` в формате `schema.name`;
  `comment` и `dag` — это контент тултипа; `cat` определяет цвет.
- **edge:** `{ from, to }` (id→id).
- Граф **обязан быть ациклическим** (раскладка строит longest-path layering по топосортировке).
Для **новых** диаграмм (deployment / оркестрация / слои dbt) готовь данные в этой же схеме
`{nodes, edges}` — это нативный вход, который Claude design отрисует тем же движком.

### 11.2 Палитра категорий (актуальная, из `lineage-app.js → CAT`)
| `cat` | Значение | color | bg |
|---|---|---|---|
| `source` | Синтетический генератор (origin) | `#e8943a` | `#241a10` |
| `stg_raw` | Источник · реплика (`ecl__stg`) | `#6b8da0` | `#141e26` |
| `stg_comp` | Источник · срез на дату | `#22b3a3` | `#0f2422` |
| `snapshot` | SCD2 snapshot (`ecl__snap`) | `#d96a9a` | `#2a1620` |
| `staging` | dbt staging · view | `#b3c34a` | `#20240f` |
| `ref` | Справочник / миграция | `#9a86e6` | `#1c1830` |
| `mart` | Витрина `f_*` / `dm_*` | `#4a90d9` | `#0f1d2e` |
| *(терминал)* | `dm_reserves_chk` | `#f0b429` | `#2a2210` |

Фон холста `#0d131c`, текст `#e6edf5`, линии `#26344a`; рёбра окрашены в цвет источника,
рёбра из `ref` — пунктиром. При добавлении категорий (например для deployment: `container`,
`network`, `volume`) — добавлять их и в `CAT`, и в `catOrder` (иначе движок упадёт на `CAT[n.cat]`).

### 11.3 Что обновлено в lineage-артефакте (текущее состояние)
`lineage-data.js` **пересобран из реального `dbt/target/manifest.json`** (точные рёбра, без
ручных пропусков): **94 узла / 196 рёбер**. Добавлено относительно прошлой версии:
- **терминал — `dm_reserves_chk`** (итоговая витрина; раньше граф обрывался на `f_reserves_amount`);
- **SCD2-снапшоты** `ecl__snap.snp_*` (5) и **dbt staging-вьюхи** `stg_*` (12) как отдельные категории;
- **узел-генератор** `data_gen/generate.py` как единый origin (в dbt-реализации источник данных —
  синтетика, а не внешние CBS/ODW; это «as-built» перспектива, в отличие от прежней «продакшн-логической»);
- ранее отсутствовавшие генерируемые источники (`r_signfcnt_limit`, `r_migr_mfo_msbgo_loan`,
  `r_migr_mfo_shareholder`, `r_migr_cdw_indv_signfcnt`, `l_ensdsc_std`, `r_lpr`).

`lineage-app.js` обновлён согласованно: новые категории в `CAT`/`catOrder`, `TERMINAL` →
`ecl__calc.dm_reserves_chk`. Граф проверен на ацикличность (94/94), отсутствие висячих рёбер и
дубликатов id. **Пересборка из manifest** (после изменений в моделях): `dbt parse` → перегенерация
`lineage-data.js` из `target/manifest.json` тем же приёмом.
