# Справочники из rdmmesh: прямая загрузка в ecl__stg + SCD2

Справочники ECL (`r_ecl_*`, `r_lnk_*`) берутся из **rdmmesh** и грузятся **напрямую в схему
`ecl__stg`** (минуя seed-CSV и `dbt seed`). Историю изменений (SCD2) по ним ведёт **dbt snapshot**.

> Коэффициенты (`r_coef_*`), `r_methodology_versions`, `r_report_dates` — это **не** справочники
> rdmmesh, они по-прежнему ведутся локально.

## Поток

```
rdmmesh REST API ──HTTP──> load_refdata.py ──INSERT──> ecl__stg.rdm__<file>   (текущее состояние)
   (distribution,            (psycopg2,                        │
    format=json-flat)         по refdata_sources.yml)          ▼
                                                    dbt snapshot (tag:rdm, strategy=check)
                                                                │
                                                                ▼
                                              ecl__snap.snp_rdm__<file>        (SCD2-история)
```

Со стороны **rdmmesh** — «плоский» экспорт справочника:
`GET /api/v1/rdm/{domain}/{codeset}/export?format=json-flat` (или `csv-flat`). Колонки = ключ(и) +
`label`/`description` + атрибуты + `effective_from`/`effective_to`, имена из схемы справочника.

Со стороны **ECL**:

| Файл | Назначение |
|------|-----------|
| `dbt/rdm/refdata_sources.yml` | какие справочники тянуть (`domain`/`codeset`), rename колонок |
| `dbt/rdm/load_refdata.py` | прямая загрузка в `ecl__stg.rdm__<file>` (DROP+CREATE+INSERT) |
| `dbt/rdm/fetch_refdata.py` | HTTP/токен-слой (переиспользуется загрузчиком); + опц. экспорт в CSV |
| `dbt/models/staging/_sources.yml` | source-группа `rdm` (схема `ecl__stg`) для снапшотов |
| `dbt/snapshots/snp_rdm__*.sql` | SCD2-снапшоты (tag:rdm) → `ecl__snap` |
| `airflow/dags/rdm__refdata_sync.py` | даг: ежедневно 05:00 → `load_refdata` → `dbt snapshot --select tag:rdm` |
| `make refdata` | то же вручную |

`effective_from/effective_to` из API переименовываются в `valid_from/valid_to`, ключ `code` → `id`
(секция `rename` в `refdata_sources.yml`).

## SCD2 (история)

Снапшоты используют `strategy='check', check_cols='all', unique_key='id',
invalidate_hard_deletes=True`:
- любое изменение колонки справочника → **новая версия строки**: старую закрывают
  (`dbt_valid_to` = время прогона), новую открывают (`dbt_valid_to` = NULL = актуальная);
- код, пропавший в rdmmesh, **закрывается** (его `dbt_valid_to` проставляется);
- актуальный срез = строки с `dbt_valid_to IS NULL`.

Таблицы истории: `ecl__snap.snp_rdm__<file>` с системными колонками `dbt_valid_from`,
`dbt_valid_to`, `dbt_scd_id`, `dbt_updated_at`.

## Включение

1. В rdmmesh завести и **опубликовать** справочники (API отдаёт только published).
2. В `dbt/rdm/refdata_sources.yml` сверить `domain`/`codeset` и `enabled: true`. При новом
   справочнике — добавить его таблицу `rdm__<file>` в source-группу `rdm` (`_sources.yml`) и
   завести снапшот `dbt/snapshots/snp_rdm__<file>.sql` (скопировать существующий, поменять имена).
3. Доступ к rdmmesh и к хранилищу — в `docker-compose.override.yml` (секция `airflow-scheduler`):
   `RDM_*` (URL/токен) и `ECL_DB_*` (Postgres). Применить: `docker compose up -d`.
4. Проверить вручную: `make refdata`, затем
   `SELECT * FROM ecl__snap.snp_rdm__... WHERE dbt_valid_to IS NULL;`.
5. Снять паузу с дага `rdm__refdata_sync` в Airflow UI.

## Устойчивость

`load_refdata.py` идемпотентен: при `RDM_STRICT=0` (по умолчанию) недоступный/незаведённый
справочник логируется и пропускается (его таблица не трогается), даг не падает. `RDM_STRICT=1` —
ронять прогон при первой ошибке.
