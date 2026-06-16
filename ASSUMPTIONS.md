# ASSUMPTIONS.md — допущения при переносе ECL/МСФО9 на dbt

Документ фиксирует все решения и допущения, принятые при восстановлении логики из
Airflow-дагов / DDL / линеджа. Бизнес-правила восстановлены **строго из исходных дагов**,
синтетика подобрана так, чтобы воспроизвести их поведение без потери целостности джойнов.

## 1. Граница «source» проекта (ключевое решение)

Оригинальные `ecl__load_*` читают из глубоких источников CBS/ODW/risk (`cbs.ledacc_det`,
`dm.dpd_out_odw`, `cbs.l_aprrecalc`, `cbs.T_ADDAGR`, `risk_data.*`), которых нет в материалах.
Поэтому **синтетика генерируется на уровне приземления `ecl__stg`** — ровно те таблицы, которые
`ecl__load_*` оставляют после себя. Код load-дагов использован как **документация семантики
колонок** (`status`, `irr`, `od_sum`, бакеты DPD и т.д.), а не как то, что запускается.

`sources` dbt-проекта = сгенерированные таблицы `ecl__stg.*` + seeds справочников `ecl__stg.r_*`.
Все справочники `r_*` (seeds + генерируемые `r_migr_*`/`r_coef_indv_reserves`), `f_indv_signfcnt_migr`
и связь `f_lnk_client_deal` живут в `ecl__stg` как инварианты данных (не специфика домена).
Расчётные метрики `ecl__calc.f_*` и витрину `dm_reserves_chk` считает dbt.

## 2. Версионирование справочников и источников

| Сущность | Механизм версионности | Решение в проекте |
|---|---|---|
| `g_clihst` | встроенный `fromdate`/`todate` | читаем как есть, фильтр `fromdate <= report_dt <= todate` |
| `r_ecl_*`, `r_lnk_*` сегменты | `valid_from`/`valid_to` | seeds, фильтр по `report_dt` |
| `r_coef_*` (PD/PD_macro/EAD/LGD) | `estimation_mnth` | берём `max(estimation_mnth) <= report_dt` |
| `f_init_ptf`, `f_dpd_*`, `f_eff_rate`, `f_bank_restr_dt`, `f_dpd30plus_month` | партиция по `report_dt` (срез на дату) | генерим по каждому срезу `report_dt`; staging фильтрует `report_dt = var('report_dt')` |
| `t_dea`, `l_dea`, `l_mortgage`, `l_mrtdea`, `g_cli` | истории нет (mutable «как есть») | **dbt snapshots** (стратегия `timestamp` по `load_dttm`); staging читает версию, актуальную на `report_dt` |

**Версия коэффициентов.** Часть дагов (`f_pd`, `f_pd_macro`, `f_ead`) фильтрует `r_coef_*` по
`load_dttm <= report_dt`, тогда как `f_stage` и описание задачи — по `estimation_mnth`. Это латентное
расхождение оригинала. **Принято единое правило `max(estimation_mnth) <= report_dt`** (макрос
`coef_estimation_mnth`) — оно согласовано с постановкой и исключает «потерянные» NULL-коэффициенты.

## 3. SCD2 / воспроизводимость прошлого

- Историческая воспроизводимость обеспечивается двумя слоями:
  1. **Партиционированные по `report_dt` приземлённые таблицы** (`f_init_ptf`, `f_dpd_*`, …): на каждую
     отчётную дату хранится свой срез. Запуск на прошлую дату берёт срез той даты («as-of» из коробки).
  2. **dbt snapshots** для изменяемых измерений без своей истории (`t_dea`, `l_dea`, `l_mortgage`,
     `l_mrtdea`, `g_cli`). Staging-модели берут версию `where dbt_valid_from <= report_dt and
     (dbt_valid_to is null or dbt_valid_to > report_dt)` — показано сквозь весь пайплайн на `stg_t_dea`,
     `stg_l_mortgage`, `stg_g_cli`.
- Генератор делает несколько срезов (по умолчанию `2025-08-31, 2025-09-30, 2025-10-31, 2025-11-30`),
  между которыми меняются: DPD/корзины, балансы (`f_init_ptf.balance` гасится), новые дефолты/реструктуризации,
  залоги, эффективная ставка. Заложены контрольные сделки, у которых стадия/бакет/резерв различаются между датами.

## 4. Эквивалент партиционирования в dbt

Физические range-партиции PostgreSQL заменены на **incremental-модели со стратегией `delete+insert`
по `report_dt`** (`incremental_predicates` / `unique_key`), что даёт идемпотентную перезапись среза на
дату — поведение, эквивалентное `recreate_partition_for_table` оригинала. Выбор `delete+insert` (а не
`insert_overwrite`) обусловлен адаптером `dbt-postgres`, где это нативная и простая стратегия.

## 5. calculated_from (jsonb-самолинедж)

Оригинал пишет в каждую `f_*` колонку `calculated_from jsonb` — снимок входов метрики. **Сохранено
один-в-один** тем же приёмом `jsonb_object_agg` через макрос `calculated_from()`, чтобы не терять
сквозную трассировку на уровне строки. Параллельно работает штатный dbt-линедж (ref/source) —
он виден в `dbt docs` и в Airflow UI через Cosmos.

## 6. Формула резервов (сверяется тестом)

- `f_reserves_pool_coef = pd * pd_macro * lgd * ead`
- `f_reserves_amount = round(bal_to0adj * coalesce(reserves_indv_coef, reserves_pool_coef), 4)`,
  `bal_to0adj = greatest(balance, 0)`.

## 7. Стадии / бакеты / залоги (восстановлено из дагов)

- `f_stage`: `greatest(стадия по сделке, max стадия по клиенту cli_biin)`; Stage 3 при дефолте/
  индив.существенности+корзина≥6/корзина 7; Stage 2 при SICR (корзины 5–6, либо PD-условие
  `cpm/fpd_lf >= 3 и cp > 0.05`); иначе Stage 1.
- `f_bucket`: Stage 3 → 7; Stage 1 → собственная корзина; иначе max корзина клиента.
- `f_main_pledge`: основной залог `row_number() over (partition by сделка order by pledge_priority) = 1`,
  учитывается только залог в статусе процесса «Принят к учету»; группировка зависит от продуктового
  сегмента (CASE: сегменты 4/5/6 → группа 2; группа залога 2 вне 4/5/6 → 9; иначе coalesce(group, 9)).
- `f_dflt_0verall_last_dt`: `greatest` по 6 триггерам (NPL 91+, реструктуризация, RFM/МСБ, банкротство,
  мошенничество, суд).
- LGD: при `month_on_default > 36` → коэф LGD = 100%.

## 8. Целостность джойнов с коэффициентами (нулевые NULL-резервы)

Домен ключей портфеля и полные сетки `r_coef_*`:
- `r_coef_pd`: `product_id (1..6) × branch_id (1..3) × bucket (1..7) × remaining_duration (4,8,12,...,100)`.
- `r_coef_pd_macro`: `product_id × bucket × remaining_duration`.
- `r_coef_ead_ttd`: `product_id × bucket × ttd (фикс. набор)`.
- `r_coef_lgd`: `pledge_group_id (1..9) × remaining_duration (= месяцы в дефолте, 0..120)`.
- Все сетки сгенерированы как **полный декартов продукт** этих ключей на `estimation_mnth = 2025-07-01`
  (одна версия `<= report_dt`), значения PD/LGD ∈ [0,1], монотонны по бакету. Поэтому доля сделок с
  NULL в `pd/pd_macro/lgd/ead` из-за отсутствия строки в справочнике — **нулевая** (проверяется тестом).
- `remaining_duration` для PD берётся как `f_rem_duration_4qmin_adj` (4..100, мин 4). Сетки PD/PD_macro
  покрывают все значения 4..100. Для LGD `remaining_duration = months_in_default`, сетка покрывает 0..120.

## 9. Маппинг синтетики к ключам справочников (чтобы джойны срабатывали)

- `t_dea.dcl_id` ∈ id из `r_lnk_prdct_to_ecl_sgmnt` (22376…23004 и т.п.) → продуктовый сегмент 1..6.
- `t_dea.bal_dep_id` ∈ id из `r_lnk_branch_to_ecl_sgmnt` (714…957) → филиальный сегмент 1..3.
- `l_mortgage.ens_id` ∈ id из `r_lnk_pledge_to_ecl_group` (602,81,121,…664) → группа залога.
- Справочникам `valid_from` расширен до `2020-01-01` (в оригинале часть имела `valid_from` ~ноябрь 2025,
  что обрезало бы ранние `report_dt`). `valid_to` = `9999-12-31`. Это единственное отклонение значений
  справочников от оригинала и сделано ради покрытия всех отчётных дат `>= 2025-08-01`.

## 10. Границы отчётной даты

Воспроизведена валидация оркестратора: `report_dt ∈ [2025-08-01, today]` (макрос `assert_report_dt` +
проверка в Airflow `Param`). Для коэффициентов `estimation_mnth = 2025-07-01 <= любая допустимая report_dt`.

## 11. Прочие допущения

- `r_migr_*` (RFM/МСБ, init_pd, restr, shareholder, indv_signfcnt) и `f_indv_signfcnt_migr` синтезированы
  небольшими согласованными наборами под `cli_biin`/`refer_id` из портфеля.
- `f_indv_signfcnt` — рекурсивная по предыдущему срезу метрика; на самом раннем срезе предыдущего состояния
  нет, считается «с нуля» (как и в оригинале через `max(report_dt) < report_dt`).
- Поле `prc_rat_eff` (эффективная ставка) генерится в диапазоне 18–56% (как ограничивает `load_eff_rate`).
- `dm_reserves_chk` реализована как **view** (`materialized: view`) — собирает все `f_*` LEFT JOIN-ами по
  `(report_dt, deal_id, deal_dep_id)` / `(report_dt, cli_id, cli_dep_id)` на базе `f_lnk_client_deal`,
  как и динамический генератор оригинала.
