#!/usr/bin/env python3
"""Грузит справочники из rdmmesh НАПРЯМУЮ в схему ecl__stg (минуя seed-CSV и dbt seed).

Для каждого включённого в rdm/refdata_sources.yml справочника:
  1. тянет опубликованную версию плоской таблицей из API rdmmesh (format=json-flat);
  2. применяет rename/columns как в seed-режиме;
  3. пишет «текущее состояние» в таблицу ecl__stg.rdm__<file> (DROP+CREATE+INSERT).

Дальше SCD2-историю по этим таблицам ведёт dbt snapshot (snapshots/snp_rdm__*.sql,
tag:rdm) — он сравнивает текущее состояние с накопленной историей и закрывает/открывает
версии строк (dbt_valid_from/dbt_valid_to). Так загрузка идёт прямо в хранилище, без seeds.

Доступ к rdmmesh — то же окружение RDM_* (см. fetch_refdata.py).
Доступ к хранилищу ECL — ECL_DB_HOST/PORT/USER/PASSWORD/NAME (заданы у airflow-scheduler).

Запуск (внутри контейнера airflow-scheduler):
  python /opt/airflow/dbt/rdm/load_refdata.py
"""
from __future__ import annotations

import os
import sys

import psycopg2
import yaml
from psycopg2 import sql

# HTTP/токен/конфиг переиспользуем из соседнего fetch_refdata (тот же каталог в sys.path).
from fetch_refdata import CONFIG, fetch_codeset, log, resolve_token

TARGET_SCHEMA = "ecl__stg"
TABLE_PREFIX = "rdm__"


def renamed_columns(payload: dict, src: dict):
    """(api_col, out_name) после rename + опционального whitelist columns — как в write_seed."""
    rename = src.get("rename") or {}
    select = src.get("columns")
    pairs = [(c, rename.get(c, c)) for c in payload["columns"]]
    if select:
        by_out = {out: api for api, out in pairs}
        pairs = [(by_out[name], name) for name in select if name in by_out]
    return pairs


def load_table(cur, table: str, pairs, rows) -> int:
    """DROP+CREATE+INSERT таблицы ecl__stg.<table> (все колонки text). Возвращает число строк."""
    ident = sql.Identifier(TARGET_SCHEMA, table)
    cols = [out for _, out in pairs]

    cur.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(ident))
    cur.execute(sql.SQL("CREATE TABLE {} ({})").format(
        ident,
        sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(c)) for c in cols),
    ))
    if rows:
        insert = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            ident,
            sql.SQL(", ").join(sql.Identifier(c) for c in cols),
            sql.SQL(", ").join(sql.Placeholder() * len(cols)),
        )
        cur.executemany(insert, [[r.get(api) for api, _ in pairs] for r in rows])
    return len(rows)


def main() -> int:
    base_url = os.environ.get("RDM_BASE_URL", "http://host.docker.internal:8080/api/v1")
    strict = os.environ.get("RDM_STRICT", "0") == "1"
    timeout = int(os.environ.get("RDM_TIMEOUT", "30"))

    cfg = yaml.safe_load(CONFIG.read_text(encoding="utf-8")) or {}
    defaults = cfg.get("defaults") or {}
    sources = [s for s in (cfg.get("sources") or []) if s.get("enabled")]
    if not sources:
        log("в refdata_sources.yml нет включённых справочников (enabled: true) — пропуск.")
        return 0

    try:
        token = resolve_token(timeout)
    except Exception as e:  # noqa: BLE001
        log(f"не удалось получить токен rdmmesh: {e}")
        if strict:
            return 1
        token = None
    log("аутентификация: " + ("Bearer-токен получен" if token else "анонимно (возможен 401)"))

    conn = psycopg2.connect(
        host=os.environ.get("ECL_DB_HOST", "postgres"),
        port=os.environ.get("ECL_DB_PORT", "5432"),
        user=os.environ.get("ECL_DB_USER", "ecl"),
        password=os.environ.get("ECL_DB_PASSWORD", "ecl"),
        dbname=os.environ.get("ECL_DB_NAME", "ecl"),
    )
    failures = 0
    try:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(TARGET_SCHEMA)))
        conn.commit()
        log(f"источник: {base_url} ; цель: {TARGET_SCHEMA} ; справочников: {len(sources)}")
        for src in sources:
            name = src.get("file", f"{src.get('domain')}.{src.get('codeset')}")
            table = TABLE_PREFIX + src["file"]
            try:
                payload = fetch_codeset(base_url, src, defaults, token, timeout)
                pairs = renamed_columns(payload, src)
                with conn.cursor() as cur:
                    n = load_table(cur, table, pairs, payload.get("rows", []))
                conn.commit()
                log(f"  ✓ {name}: {n} строк, версия {payload.get('version')} "
                    f"(hash {str(payload.get('content_hash'))[:12]}) -> {TARGET_SCHEMA}.{table}")
            except Exception as e:  # noqa: BLE001
                conn.rollback()
                failures += 1
                log(f"  ✗ {name}: {type(e).__name__}: {e} — таблица не изменена")
    finally:
        conn.close()

    if failures:
        log(f"завершено с ошибками по {failures} справочник(ам)")
        return 1 if strict else 0
    log("все включённые справочники загружены в ecl__stg")
    return 0


if __name__ == "__main__":
    sys.exit(main())
