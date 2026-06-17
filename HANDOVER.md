# Записка для бизнес-домена — сопровождение ECL/МСФО9 dbt-проекта

Короткая шпаргалка для команды, принимающей проект на сопровождение в своё хранилище PostgreSQL 16.

## 1. Слои и где что лежит

| Слой | Где | Материализация | Назначение |
|---|---|---|---|
| Источники | `ecl__stg.*` | таблицы (синтетика/загрузка) | приземлённые источники, граница `source` |
| Справочники | `dbt/seeds/*.csv` → `ecl__stg.r_*` | seed | сегменты, группы залогов, сетки коэффициентов |
| Gen-источники | `ecl__stg.r_migr_*` / `r_coef_indv_reserves` / `f_indv_signfcnt_migr` | таблицы (генератор) | миграции/индив., зависят от портфеля |
| Связь клиент↔сделка | `ecl__stg.f_lnk_client_deal` | incremental (delete+insert) | инвариант данных, база витрины (не специфика домена) |
| SCD2 | `ecl__snap.snp_*` | snapshot | история изменяемых измерений |
| Staging | `ecl__stg.stg_*` | view | типизация + чтение «на report_dt» |
| Метрики | `ecl__calc.f_*` | incremental (delete+insert) | расчёт метрик кредитного риска |
| Витрина | `ecl__calc.dm_reserves_chk` | view | сборка всех метрик (состав — динамически из графа) |
| История метрик | `ecl__hist.snp_f_*` | snapshot (check по `metric_val`) | SCD2-история результата (knowledge-time) для воспроизведения/рестейтментов |
| Реестр прогонов | `ecl__audit.run_ledger` | таблица | координаты прогона (версия методики, git, контрольная сумма) |
| Сценарные расчёты | `ecl__scen.*` | dbt (`--target scen`, `ta__ecl_scen`) | воспроизведение прошлых расчётов / what-if (read-only на прод) |

## 2. Соответствие «старый Airflow-даг → новая dbt-модель»

| Оригинальный даг | dbt-модель | Грань |
|---|---|---|
| `ecl__f_lnk_client_deal` | `marts/f_lnk_client_deal` (схема `ecl__stg`) | сделка |
| `ecl__f_bal_to0adj` | `marts/f_bal_to0adj` | сделка |
| `ecl__f_rem_duration` | `marts/f_rem_duration` | сделка |
| `ecl__f_rem_duration_4qmin_adj` | `marts/f_rem_duration_4qmin_adj` | сделка |
| `ecl__f_dpd_basket` | `marts/f_dpd_basket` | сделка |
| `ecl__f_prdct_sgmnt` / `ecl__f_branch_sgmnt` | `marts/f_prdct_sgmnt` / `f_branch_sgmnt` | сделка |
| `ecl__f_pledge` | `marts/f_pledge` | договор (dea) |
| `ecl__f_main_pledge` / `..._allocated_mrkt_val` | `marts/f_main_pledge` / `..._allocated_mrkt_val` | сделка |
| `ecl__f_dflt_dpd/restr/fraud_last_dt` | `marts/f_dflt_dpd/restr/fraud_last_dt` | сделка |
| `ecl__f_dflt_bankruptcy/court_last_dt` | `marts/f_dflt_bankruptcy/court_last_dt` | **клиент** |
| `ecl__f_dflt_0verall_last_dt` | `marts/f_dflt_0verall_last_dt` | сделка |
| `ecl__f_indv_signfcnt` | `marts/f_indv_signfcnt` | сделка (рекурс. по пред. срезу) |
| `ecl__f_cure_deals_list` | `marts/f_cure_deals_list` | сделка |
| `ecl__f_months_since_last_dflt` / `..._in_dflt` | `marts/f_months_since_last_dflt` / `f_months_in_dflt` | сделка |
| `ecl__f_lgd_given_pledge_realization` | `marts/f_lgd_given_pledge_realization` | сделка |
| `ecl__f_stage` / `ecl__f_bucket` | `marts/f_stage` / `f_bucket` | сделка |
| `ecl__f_lgd` / `f_pd` / `f_pd_macro` / `f_ead` | `marts/f_lgd` / `f_pd` / `f_pd_macro` / `f_ead` | сделка |
| `ecl__f_reserves_pool_coef` / `..._amount` | `marts/f_reserves_pool_coef` / `f_reserves_amount` | сделка |
| `ecl__dm_reserves_chk` (динамический VIEW) | `marts/dm_reserves_chk` (view) | сделка/клиент |
| `ecl__load_*` (загрузка источников) | **не переносится** — синтетика на уровне `ecl__stg` (ASSUMPTIONS §1) |
| `ecl__create_ref_*` / `ecl__load_migr_*` | `seeds/r_*` и генерируемые `ecl__stg.r_migr_*` |

Замены при переносе SQL: `'{report_dt}'` → `{{ report_dt() }}`; таблицы → `ref()`/`source()`;
`INSERT INTO ... SELECT` → просто `SELECT` (материализует dbt); `recreate_partition` →
incremental `delete+insert` по `report_dt`. Самолинедж `calculated_from` сохранён макросом `calculated_from()`.

## 3. Как добавить НОВУЮ метрику `f_<x>`

1. Создать `dbt/models/marts/f_<x>.sql`:
   ```sql
   with metric_inputs as (
       select d.deal_id, d.deal_dep_id, d.deal_no, d.refer_id, /* ... входы ... */
       from {{ ref('f_lnk_client_deal') }} d
       /* left join другие {{ ref('f_...') }} ... and X.report_dt = {{ report_dt() }} */
       where d.report_dt = {{ report_dt() }}
   )
   select {{ report_dt() }} as report_dt, mi.deal_id, mi.deal_dep_id, mi.deal_no, mi.refer_id,
          <выражение> as metric_val,
          {{ calculated_from('mi', ['deal_id','deal_dep_id','deal_no','refer_id']) }} as calculated_from,
          now() as load_dttm
   from metric_inputs mi
   ```
   Грань по умолчанию `(report_dt, deal_id, deal_dep_id)`. Для клиентской грани добавить
   `{{ config(unique_key=['report_dt','cli_id','cli_dep_id']) }}`.
2. Добавить колонку в `marts/dm_reserves_chk.sql` (в список `deal_metrics`, если грань сделки).
3. Тесты — в `models/marts/_marts.yml`.
4. `dbt build --vars '{report_dt: ...}'`. В Airflow метрика появится автоматически (Cosmos читает граф dbt).

## 4. Версионирование коэффициентов
Все `r_coef_*` версионны по `estimation_mnth`; единое правило — `max(estimation_mnth) <= report_dt`
(макрос `coef_estimation_mnth`). Новый срез коэффициентов = новые строки seed с новым `estimation_mnth`
+ `dbt seed`.

## 5. Эксплуатация
- Регулярный прогон: Airflow DAG `ecl__0rchestrator` (Param `report_dt`) — Cosmos-граф (source-снапшоты →
  staging → марты → metric-снапшоты `ecl__hist` → тесты) + `log_run_ledger` (координаты в `ecl__audit`).
- Идемпотентность: повторный прогон на ту же дату перезаписывает срез (delete+insert), без дублей;
  metric-снапшот (стратегия `check`) новую версию НЕ плодит, если `metric_val` не изменился.
- Качество: `dbt test` обязан быть зелёным; красный `assert_no_null_coefficients` = появилась комбинация
  ключей портфеля без строки в `r_coef_*` (пополнить сетку).

## 6. Воспроизводимость прошлых расчётов (scen-контур)
Полный runbook — `docs/scen_handover.md` и `docs/versioning.md`. Кратко для домена:
- **Воспроизведение для аудита** — DAG `ecl__scen_orchestrator` (Trigger w/ config `report_dt`): пересчёт
  той версией методики (git-тег из реестра `r_methodology_versions`), что была актуальна на дату, по
  данным as-of, в изолированной схеме `ecl__scen` под учёткой `ta__ecl_scen`. Сверка с эталоном из
  `ecl__audit.run_ledger` **в пределах допуска (~1%)** — НЕ бит-в-бит.
- **Исправление прода (backfill)** — DAG `ecl__backfill` (диапазон дат, `version_policy`
  `latest`/`pinned`/`effective`). Рестейтмент сохраняется новой версией в `ecl__hist`.
- **Версия методики** тегируется в git (`ifrs9-vX.Y`) по утверждению методкомитета и заносится в реестр.
