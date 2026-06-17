#!/usr/bin/env python3
"""
Воспроизведение прошлого расчёта резервов (scen-контур) — «вся магия» сценарного DAG.

Поток (coarse-grained), всё под учёткой ta__ecl_scen (изоляция):
  1) resolve   — по report_dt из реестра r_methodology_versions берём git-тег методики;
                 из run_ledger — knowledge-time K и golden-сумму оригинального прод-прогона.
  2) materialize — git clone нужного тега в /tmp (если есть репо и тег), иначе текущий проект
                 (для ifrs9-v1.0 == развёрнутый код). dbt_packages переиспользуем (без сети).
  3) seed      — чистим ecl__scen и сеем предыдущие срезы рекурсивной метрики (f_indv_signfcnt)
                 as-of K из ecl__hist.snp_f_* (чтобы рекурсия читала корректное прошлое).
  4) run       — dbt run --target scen --select staging marts --vars report_dt=R.
  5) reconcile — |scen.f_reserves_amount(R) − golden| / golden ≤ tolerance.

Запуск всегда на ОДНУ report_dt. Прод (ecl__calc) не трогается (учётка read-only на проде).

Пример:
  python scen_reproduce.py --report-dt 2025-09-30
  python scen_reproduce.py --report-dt 2025-09-30 --git-tag ifrs9-v1.0 --tolerance 0.01
"""
import argparse
import os
import shutil
import subprocess
import sys
import uuid

import psycopg2

DBT = os.environ.get("DBT_EXECUTABLE", "/opt/dbt-venv/bin/dbt")
DEFAULT_PROJECT = "/opt/airflow/dbt"      # развёрнутый проект (== latest); fallback и источник dbt_packages
REPO = os.environ.get("SCEN_REPO_DIR", "/opt/airflow/repo")  # монтируется для git clone тегов (локально)

# Способ доставки кода нужной версии методики (pluggable):
#   project-dir — КОРП: проект ВШИТ в иммутабельный per-tag образ ecl-dbt:<tag> (SCEN_PROJECT_DIR),
#                 clone не нужен, /tmp не используется;
#   local-git   — ЛОКАЛЬНО: git clone тега из смонтированного репо в /tmp.
SCEN_MATERIALIZE = os.environ.get("SCEN_MATERIALIZE", "local-git")
SCEN_PROJECT_DIR = os.environ.get("SCEN_PROJECT_DIR", DEFAULT_PROJECT)


def connect():
    return psycopg2.connect(
        host=os.environ.get("ECL_DB_HOST", "postgres"),
        port=os.environ.get("ECL_DB_PORT", "5432"),
        dbname=os.environ.get("ECL_DB_NAME", "ecl"),
        user=os.environ.get("ECL_SCEN_DB_USER", "ta__ecl_scen"),
        password=os.environ.get("ECL_SCEN_DB_PASSWORD", "ta__ecl_scen"),
    )


def log(msg):
    print(f"[scen-repro] {msg}", flush=True)


def resolve(cur, report_dt, methodology_version):
    if methodology_version:
        tag = methodology_version
    else:
        cur.execute(
            "select git_tag from ecl__stg.r_methodology_versions "
            "where %s between valid_from and valid_to order by valid_from desc limit 1",
            (report_dt,),
        )
        row = cur.fetchone()
        if not row:
            sys.exit(f"[scen-repro] в реестре нет версии методики на {report_dt}")
        tag = row[0]
    cur.execute(
        "select logged_at, reserves_sum from ecl__audit.run_ledger "
        "where report_dt=%s and target_name='dev' order by logged_at desc limit 1",
        (report_dt,),
    )
    led = cur.fetchone()
    knowledge_ts = led[0] if led else None
    golden = led[1] if led else None
    return tag, knowledge_ts, golden


def materialize_project(tag, project_dir_override):
    # 1) явный override каталога (CLI)
    if project_dir_override:
        log(f"materialize=project-dir (override): {project_dir_override}")
        return project_dir_override, None
    # 2) КОРП: иммутабельный per-tag образ — проект ВШИТ, ни clone, ни /tmp
    if SCEN_MATERIALIZE == "project-dir":
        log(f"materialize=project-dir (immutable artifact): {SCEN_PROJECT_DIR}")
        return SCEN_PROJECT_DIR, None
    # 3) ЛОКАЛЬНО: git clone тега из смонтированного репо в /tmp
    if SCEN_MATERIALIZE == "local-git" and tag and os.path.isdir(os.path.join(REPO, ".git")):
        wt = f"/tmp/scen-{tag}-{uuid.uuid4().hex[:8]}"
        log(f"materialize=local-git: clone тега {tag} -> {wt}")
        subprocess.run(["git", "clone", "--quiet", "--branch", tag, REPO, wt], check=True)
        # переиспользуем уже скачанные пакеты dbt (без обращения к сети)
        src_pkgs = os.path.join(DEFAULT_PROJECT, "dbt_packages")
        if os.path.isdir(src_pkgs):
            shutil.copytree(src_pkgs, os.path.join(wt, "dbt", "dbt_packages"), dirs_exist_ok=True)
        return os.path.join(wt, "dbt"), wt
    log(f"репо {REPO} недоступно — использую развёрнутый проект {DEFAULT_PROJECT} (== latest)")
    return DEFAULT_PROJECT, None


def prep_scen(cur, report_dt, knowledge_ts):
    # чистим ecl__scen (эфемерный мир сценария)
    cur.execute("""
        do $$ declare r record; begin
          for r in select tablename from pg_tables where schemaname='ecl__scen' loop
            execute format('drop table if exists ecl__scen.%I cascade', r.tablename); end loop;
          for r in select viewname from pg_views where schemaname='ecl__scen' loop
            execute format('drop view if exists ecl__scen.%I cascade', r.viewname); end loop;
        end $$;""")
    # сеем предыдущие срезы рекурсивной метрики as-of K (faithful: значения как на оригинале)
    asof = "and dbt_valid_from <= %(k)s and (dbt_valid_to is null or dbt_valid_to > %(k)s)" if knowledge_ts else ""
    cur.execute(f"""
        create table ecl__scen.f_indv_signfcnt as
        select report_dt, deal_id, deal_dep_id, deal_no, refer_id, metric_val, calculated_from, load_dttm
        from ecl__hist.snp_f_indv_signfcnt
        where report_dt < %(r)s {asof}""",
        {"r": report_dt, "k": knowledge_ts})
    seeded = cur.rowcount
    log(f"посеяно предыдущих срезов f_indv_signfcnt: {seeded} (as-of {knowledge_ts})")


def dbt_run_scen(project_dir, report_dt):
    cmd = [DBT, "run", "--project-dir", project_dir, "--profiles-dir", project_dir,
           "--target", "scen", "--select", "staging", "marts",
           "--vars", f"{{report_dt: {report_dt}}}"]
    log("dbt: " + " ".join(cmd))
    env = os.environ.copy()
    # dbt-loom ищет конфиг в cwd; запускаем из project_dir и явно укажем путь
    env["DBT_LOOM_CONFIG_PATH"] = os.path.join(project_dir, "dbt_loom.config.yml")
    subprocess.run(cmd, check=True, cwd=project_dir, env=env)


def reconcile(cur, report_dt, golden, tolerance):
    cur.execute("select coalesce(sum(round(metric_val,4)),0) "
                "from ecl__scen.f_reserves_amount where report_dt=%s", (report_dt,))
    scen_sum = cur.fetchone()[0]
    log(f"scen reserves_sum = {scen_sum}")
    if golden is None:
        log("в run_ledger нет golden-суммы для этой даты — сверка пропущена (только пересчёт)")
        return True, scen_sum, None, None
    diff = abs(float(scen_sum) - float(golden))
    rel = diff / abs(float(golden)) if float(golden) else (0.0 if diff == 0 else 1.0)
    ok = rel <= tolerance
    log(f"golden = {golden} | отклонение abs={diff:.4f} rel={rel:.6%} | допуск={tolerance:.4%} -> "
        + ("СОШЛОСЬ" if ok else "РАСХОЖДЕНИЕ"))
    return ok, scen_sum, golden, rel


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report-dt", required=True)
    ap.add_argument("--methodology-version", default=None, help="git-тег версии методики (иначе из реестра)")
    ap.add_argument("--knowledge-ts", default=None, help="knowledge-time as-of (иначе из run_ledger)")
    ap.add_argument("--tolerance", type=float, default=0.01)
    ap.add_argument("--project-dir", default=None, help="переопределить каталог dbt-проекта (вместо git clone)")
    args = ap.parse_args()
    report_dt = args.report_dt

    with connect() as conn:
        with conn.cursor() as cur:
            tag, knowledge_ts, golden = resolve(cur, report_dt, args.methodology_version)
    if args.knowledge_ts:
        knowledge_ts = args.knowledge_ts
    log(f"report_dt={report_dt} | версия методики={tag} | knowledge-time={knowledge_ts} | golden={golden}")

    project_dir, cleanup_dir = materialize_project(tag, args.project_dir)
    try:
        with connect() as conn:
            with conn.cursor() as cur:
                prep_scen(cur, report_dt, knowledge_ts)
            conn.commit()
        dbt_run_scen(project_dir, report_dt)
        with connect() as conn:
            with conn.cursor() as cur:
                ok, scen_sum, golden, rel = reconcile(cur, report_dt, golden, args.tolerance)
    finally:
        if cleanup_dir and os.path.isdir(cleanup_dir):
            shutil.rmtree(cleanup_dir, ignore_errors=True)

    log("=" * 60)
    log(f"ВОСПРОИЗВЕДЕНИЕ {report_dt} ({tag}): " + ("OK — в допуске" if ok else "FAIL — вне допуска"))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
