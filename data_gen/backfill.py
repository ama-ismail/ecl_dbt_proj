#!/usr/bin/env python3
"""
Backfill-ИСПРАВЛЕНИЕ прошлых расчётов в ПРОД (ecl__calc) — цикл по report_dt от date_from до date_to,
ПО ОДНОЙ дате за итерацию (расчёт всегда на одну дату). Это НЕ сценарий: пишет в прод под учёткой ecl.

Для каждой даты: dbt build --target dev (источники-снапшоты -> staging -> марты -> metric-снапшоты ->
тесты, в порядке зависимостей) + log_run. Стратегия check у metric-снапшотов СОХРАНЯЕТ оригинал и
фиксирует рестейтмент новой knowledge-версией (history не теряется).

version_policy:
  latest   — развёрнутый код для всех дат (исправляем данные/поверх свежей методики);
  pinned   — один тег (--pinned-tag) на весь диапазон (новая методика задним числом);
  effective— каждую дату её исторической версией из реестра (исправление только ДАННЫХ).
pinned/effective материализуют старый код через materialize_project (git clone тега / иммутабельный
образ — как в scen_reproduce). В локальном демо ifrs9-v1.0 == текущий код.
"""
import argparse
import os
import shutil
import subprocess
import sys

import psycopg2
from scen_reproduce import materialize_project, DBT  # переиспользуем доставку версии


def connect():
    return psycopg2.connect(
        host=os.environ.get("ECL_DB_HOST", "postgres"),
        port=os.environ.get("ECL_DB_PORT", "5432"),
        dbname=os.environ.get("ECL_DB_NAME", "ecl"),
        user=os.environ.get("ECL_DB_USER", "ecl"),
        password=os.environ.get("ECL_DB_PASSWORD", "ecl"),
    )


def log(m):
    print(f"[backfill] {m}", flush=True)


def dates_in_range(cur, d_from, d_to):
    cur.execute(
        "select report_dt from ecl__stg.r_report_dates where report_dt between %s and %s order by report_dt",
        (d_from, d_to),
    )
    return [r[0] for r in cur.fetchall()]


def resolve_tag(cur, dt, policy, pinned):
    if policy == "latest":
        return None
    if policy == "pinned":
        return pinned
    cur.execute(  # effective
        "select git_tag from ecl__stg.r_methodology_versions "
        "where %s between valid_from and valid_to order by valid_from desc limit 1",
        (dt,),
    )
    r = cur.fetchone()
    return r[0] if r else None


def build_one(dt, tag, dry_run):
    project_dir, cleanup_dir = materialize_project(tag, None)
    cmd = [DBT, "build", "--project-dir", project_dir, "--profiles-dir", project_dir,
           "--target", "dev", "--vars", f"{{report_dt: {dt}}}"]
    log(("DRY: " if dry_run else "build: ") + " ".join(cmd))
    if dry_run:
        return
    env = os.environ.copy()
    env["DBT_LOOM_CONFIG_PATH"] = os.path.join(project_dir, "dbt_loom.config.yml")
    try:
        subprocess.run(cmd, check=True, cwd=project_dir, env=env)
        subprocess.run(["python", os.path.join(os.path.dirname(__file__), "log_run.py"),
                        "--report-dt", str(dt), "--cmd", "backfill", "--git-tag", tag or ""], check=True)
    finally:
        if cleanup_dir and os.path.isdir(cleanup_dir):
            shutil.rmtree(cleanup_dir, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date-from", required=True)
    ap.add_argument("--date-to", required=True)
    ap.add_argument("--version-policy", choices=["latest", "pinned", "effective"], default="latest")
    ap.add_argument("--pinned-tag", default=None)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    if a.version_policy == "pinned" and not a.pinned_tag:
        sys.exit("[backfill] --pinned-tag обязателен при version-policy=pinned")

    with connect() as conn:
        with conn.cursor() as cur:
            dates = dates_in_range(cur, a.date_from, a.date_to)
    if not dates:
        sys.exit(f"[backfill] нет отчётных дат в диапазоне {a.date_from}..{a.date_to}")
    log(f"даты: {[str(d) for d in dates]} | policy={a.version_policy}")

    for dt in dates:
        with connect() as conn:
            with conn.cursor() as cur:
                tag = resolve_tag(cur, dt, a.version_policy, a.pinned_tag)
        log(f"=== {dt} (версия методики={tag or 'latest'}) ===")
        build_one(dt, tag, a.dry_run)

    log(f"backfill завершён: {len(dates)} дат")


if __name__ == "__main__":
    main()
