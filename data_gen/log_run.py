#!/usr/bin/env python3
"""
Запись прод-прогона в ecl__audit.run_ledger — для прод-DAG (в airflow-контейнере нет psql,
но есть psycopg2). Аналог postgres/log_run.sql, но через psycopg2 (надёжно коммитит).

Подключается как ПРОД (ecl). Координаты: версию методики/тег берёт из реестра по report_dt
(если не передано явно), git_sha — из смонтированного репо, контрольную сумму — из ecl__calc.

Вызов из DAG после мартов+снапшотов:
  python /opt/airflow/data_gen/log_run.py --report-dt 2025-09-30 --cmd build
"""
import argparse
import os
import subprocess

import psycopg2


def connect():
    return psycopg2.connect(
        host=os.environ.get("ECL_DB_HOST", "postgres"),
        port=os.environ.get("ECL_DB_PORT", "5432"),
        dbname=os.environ.get("ECL_DB_NAME", "ecl"),
        user=os.environ.get("ECL_DB_USER", "ecl"),
        password=os.environ.get("ECL_DB_PASSWORD", "ecl"),
    )


def git_sha(repo):
    try:
        return subprocess.check_output(
            ["git", "-C", repo, "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL
        ).decode().strip()
    except Exception:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report-dt", required=True)
    ap.add_argument("--cmd", default="build")
    ap.add_argument("--methodology-version", default=None)
    ap.add_argument("--git-tag", default=None)
    ap.add_argument("--git-sha", default=None)
    ap.add_argument("--repo", default="/opt/airflow/repo")
    a = ap.parse_args()

    with connect() as conn:
        with conn.cursor() as cur:
            tag = a.git_tag or a.methodology_version
            if not tag:
                cur.execute(
                    "select git_tag from ecl__stg.r_methodology_versions "
                    "where %s between valid_from and valid_to order by valid_from desc limit 1",
                    (a.report_dt,),
                )
                row = cur.fetchone()
                tag = row[0] if row else None
            meth = a.methodology_version or tag or "dev"
            sha = a.git_sha or git_sha(a.repo)
            cur.execute(
                "select count(*), coalesce(sum(round(metric_val,4)),0) "
                "from ecl__calc.f_reserves_amount where report_dt=%s",
                (a.report_dt,),
            )
            rows, rsum = cur.fetchone()
            cur.execute("select version()")
            pgv = cur.fetchone()[0]
            cur.execute(
                """insert into ecl__audit.run_ledger
                   (command, target_name, report_dt, methodology_version, git_tag, git_sha,
                    dbt_version, adapter, pg_version, run_started_at, reserves_rows, reserves_sum)
                   values (%s,'dev',%s,%s,%s,%s,%s,'postgres',%s,now(),%s,%s)""",
                (a.cmd, a.report_dt, meth, tag, sha, os.environ.get("DBT_VERSION"), pgv, rows, rsum),
            )
        conn.commit()
    print(f"[run_ledger] прогон {a.report_dt} записан: meth={meth} tag={tag} rows={rows} sum={rsum}", flush=True)


if __name__ == "__main__":
    main()
