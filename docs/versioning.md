# Версионирование: данные, методика, расчёты (IFRS9 ECL)

Документ фиксирует, как проект обеспечивает **воспроизводимость прошлых расчётов резервов**
(в пределах допуска округления) и как dbt+Airflow переключаются между версиями git-проекта
при разных типах прогонов.

Три оси воспроизводимости:
1. **Данные** — версионируются: источники SCD2 в `ecl__snap` + партиции по `report_dt`;
   справочники (seeds в `ecl__stg`, в целевой архитектуре — RDM SCD2).
2. **Методика** — версия dbt-проекта, зафиксированная git-тегом (модели + макросы + сиды атомарно).
3. **Результат** — SCD2-история метрик (knowledge-time) в `ecl__hist` (см. ниже).

Расчёт резервов **всегда на одну `report_dt`**, не на период (backfill — это цикл по датам).

---

## 1. Схемы

| Схема | Содержимое | Кто пишет |
|---|---|---|
| `ecl__stg` | источники + инварианты (сиды `r_*`, `f_lnk_client_deal`) | генератор/прод, read-only для scen |
| `ecl__snap` | SCD2-снапшоты источников (`snp_t_dea`, …) | прод (`dbt snapshot`, source) |
| `ecl__calc` | живые марты `f_*` + витрина `dm_reserves_chk` (текущий результат) | прод |
| `ecl__hist` | **SCD2-история метрик** `snp_f_*` (knowledge-time) | прод (`dbt snapshot`, metric_history) |
| `ecl__scen` | сценарные расчёты (воспроизведение/what-if) | `ta__ecl_scen` |

---

## 2. SCD2-история результата (`ecl__hist`)

Живые марты `ecl__calc.f_*` **не трогаются** (остаются быстрыми, pruned по `report_dt`).
История пишется **dbt-снапшотами поверх мартов** в отдельные `ecl__hist.snp_f_*`:

- структура `snp_f_*` = все колонки марта + `dbt_valid_from` / `dbt_valid_to` (NULL=текущая) / `dbt_scd_id`;
- грань (`unique_key`) — суррогат над `(report_dt, deal_id, deal_dep_id)` (или cli-ключи);
- стратегия **`check` по `metric_val`** (НЕ `timestamp` — `load_dttm=now()` менялся бы каждый прогон).

**Двойной запуск в один день:** новая версия создаётся **только если `metric_val` изменился**.
Идемпотентный повтор/ретрай → версия не плодится. Рестейтмент (другое значение) → обе версии
сохраняются, различимы по `dbt_valid_from/to`.

**Дисциплина:** снапшот метрик — финальный шаг каждого официального прогона (`run → snapshot`).
`dbt build` упорядочивает сам: source-снапшоты → staging → марты → metric-снапшоты (зависят от мартов).

Запуск истории отдельно: `dbt snapshot --select tag:metric_history` (метрики),
`dbt snapshot --exclude tag:metric_history` (источники).

---

## 3. Версия методики в git

- **Единица версионирования = весь проект**, зафиксированный annotated git-тегом `ifrs9-vX.Y`
  (тегируется по утверждению методкомитета, со ссылкой на приказ).
- **Реестр эффективных дат** — сид `r_methodology_versions` (в `ecl__stg`):
  `version|git_tag|valid_from|valid_to|approval_ref|description`. Отвечает «какой код был актуален
  на `report_dt`» — бизнес-атрибут, не дата коммита. Резолв тега:
  ```sql
  select git_tag from ecl__stg.r_methodology_versions
  where :report_dt between valid_from and valid_to order by valid_from desc limit 1;
  ```

### Реестр прогонов `ecl__audit.run_ledger`

По строке на каждый **прод**-прогон `run/build` — координаты воспроизведения и сверки:
`report_dt, methodology_version, git_tag, git_sha, dbt_version, pg_version, run_started_at,
logged_at` (knowledge-time `K`) + контрольная сумма результата (`reserves_rows`, `reserves_sum`).

Пишется **оркестратором через psql** (`postgres/log_run.sql`, цель `make log-run`) ПОСЛЕ dbt —
а не dbt-хуком on-run-end: `run_query` с INSERT внутри хука dbt-postgres не коммитится. Оркестратор
и так знает `git_tag/git_sha` (из checkout) и передаёт их. Сценарные прогоны в прод-леджер не пишут
(учётка `ta__ecl_scen` — read-only на `ecl__audit`).

Воспроизведение берёт из `run_ledger` координаты оригинала: `git_tag` (версия методики),
`logged_at` (knowledge-time `K` для as-of посева) и `reserves_sum` (golden-эталон для сверки в допуске).

---

## 4. Как DAG'и переключаются между версиями git

**Принцип:** код DAG'ов — всегда последняя версия (Airflow GitDagBundle/`main`). Версия dbt-ПРОЕКТА,
который DAG исполняет, выбирается per-run и материализуется в **изолированный** `git worktree`
(`--project-dir`). Стандартный прогон git-операций не делает — использует развёрнутую (последнюю)
версию. Worktree никогда не трогают развёрнутую копию.

| Сценарий | target/схема | учётка | git-ref | даты |
|---|---|---|---|---|
| Стандартный (ручной/расписание) | `prod`/`ecl__calc` | прод | **развёрнутый latest** (без checkout) | одна |
| Воспроизведение для аудита | `scen`/`ecl__scen` | `ta__ecl_scen` | **тег по реестру** | одна |
| Backfill-исправление | `prod`/`ecl__calc` | прод | политика `effective`/`pinned`/`latest` | **цикл** дат |
| Тест сценарной модели | `scen`/`ecl__scen` | `ta__ecl_scen` | **ветка/коммит** (default HEAD) | одна+ |

git-команды (scen-DAG, воспроизведение):
```bash
git -C $REPO fetch --tags --quiet
git -C $REPO worktree add --detach $WT $TAG          # изолированная копия тега vX
#   fallback без локального .git: git clone --branch $TAG --depth 1 $REPO_URL $WT
# seed предыдущих срезов as-of K из ecl__hist.snp_f_* в ecl__scen (для рекурсии)
dbt run --project-dir $WT/dbt --target scen --select staging marts --vars "{report_dt: $R}"
# reconcile scen vs golden (snp_f_* as-of K) в допуске
git -C $REPO worktree remove --force $WT
```
В worktree тега берётся **только `dbt/`** (`--project-dir $WT/dbt`); DAG-код исполняется текущий —
«оркестрация свежая, методика — пинованная».

**Backfill-исправление** (прод, диапазон): цикл по `report_dt` (одна дата за итерацию),
`version_policy`: `effective` (каждую дату — её историческим тегом, для исправления данных) /
`pinned(tag)` / `latest` (новая методика задним числом). После каждой итерации — metric-снапшот
(стратегия `check` сохраняет оригинал, фиксирует рестейтмент новой knowledge-версией).

---

## 5. Физика воспроизведения (snapshot-схема)

`ecl__hist.snp_f_*` — это **запись истории и эталон сверки**, а НЕ движок расчёта. Воспроизведение
**пересчитывает `report_dt` заново** старым кодом (тег `vX`) по as-of источникам, а снапшоты дают
рекурсии корректное прошлое (as-of `K`) и служат golden-эталоном для сверки в пределах допуска.

```
resolve (R→tag vX по реестру; R→K по run-ledger)
  → git worktree vX
  → seed: insert в ecl__scen.f_* срезов report_dt<R as-of K из ecl__hist.snp_f_*
  → dbt run --project-dir $WT/dbt --target scen --select staging marts --vars report_dt=R
  → reconcile: |scen.f_reserves_amount(R) − snp.f_reserves_amount(R as-of K)| ≤ допуск
  → cleanup
```

Где `K` — knowledge-time оригинального прод-прогона (из run-ledger). Изоляция: `ta__ecl_scen`
читает `ecl__stg`/`ecl__snap`/`ecl__calc`/`ecl__hist`, пишет только в `ecl__scen`.
