"""
Домен «кредитные риски» (team: credit_risk) — dbt-пайплайн ECL/МСФО9 через Cosmos.

Запускается из ОБЩЕГО оркестратора (Airflow 3.2 платформы data-platform), но в
ИЗОЛИРОВАННОМ bundle команды credit_risk: своя DAG-команда, свои Connections/Variables,
свои лимиты ресурсов. Cosmos разворачивает dbt-граф ECL (модель/тест = задача Airflow).

Версия для Airflow 3.2 (операторы из providers.standard, Cosmos LoadMode.DBT_MANIFEST).
dbt-проект ECL примонтирован в платформенный Airflow как /opt/airflow/ecl_dbt.
Креды БД берутся ТОЛЬКО из team-scoped connection `ecl_postgres`.

"""
import os
from datetime import datetime

from airflow import DAG
try:
    # Airflow 3.x (платформенный data-platform): операторы вынесены в providers.standard
    from airflow.providers.standard.operators.empty import EmptyOperator
except ModuleNotFoundError:
    # Airflow 2.x (локальный ECL-стек 2.10.5): EmptyOperator в core
    from airflow.operators.empty import EmptyOperator

from cosmos import (
    DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig,
)
from cosmos.constants import ExecutionMode, TestBehavior, LoadMode
from cosmos.profiles import PostgresUserPasswordProfileMapping

# Путь к dbt-проекту ECL. На платформе data-platform он монтируется как /opt/airflow/ecl_dbt,
# в локальном ECL-стеке — как /opt/airflow/dbt. Берём из env ECL_DBT_PROJECT_DIR, иначе авто:
# первый существующий (платформенный приоритетнее), иначе платформенный по умолчанию.
ECL_PROJECT_DIR = os.environ.get("ECL_DBT_PROJECT_DIR") or next(
    (p for p in ("/opt/airflow/ecl_dbt", "/opt/airflow/dbt")
     if os.path.exists(os.path.join(p, "dbt_project.yml"))),
    "/opt/airflow/ecl_dbt",
)
DBT_EXECUTABLE = "/opt/dbt-venv/bin/dbt"

profile_config = ProfileConfig(
    profile_name="ecl",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="ecl_postgres",
        profile_args={"schema": "ecl__test", "dbname": "ecl"},
    ),
)

execution_config = ExecutionConfig(
    dbt_executable_path=DBT_EXECUTABLE,
    execution_mode=ExecutionMode.LOCAL,
)

default_args = {"owner": "credit-risk-domain", "retries": 0}

with DAG(
    dag_id="credit_risk_ecl_pipeline",
    description="Домен credit_risk: ECL/МСФО9 dbt (Cosmos) на report_dt",
    start_date=datetime(2025, 8, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["team:credit_risk", "domain:credit_risk", "cosmos", "dbt", "ecl"],
    # --- Разграничение ресурсов на уровне DAG (домен credit_risk) ---
    max_active_tasks=3,     # не более 3 параллельных задач у этого DAG
    max_active_runs=1,      # один прогон одновременно (идемпотентность среза report_dt)
    params={"report_dt": "2025-08-31"},
) as dag:

    start = EmptyOperator(task_id="start")

    dbt_ecl = DbtTaskGroup(
        group_id="dbt_ecl",
        project_config=ProjectConfig(
            ECL_PROJECT_DIR,
            manifest_path=f"{ECL_PROJECT_DIR}/target/manifest.json",
        ),
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_ALL,
            dbt_executable_path=DBT_EXECUTABLE,
        ),
        operator_args={
            "install_deps": False,
            "vars": '{"report_dt": "{{ params.report_dt }}"}',
        },
        default_args=default_args,
    )

    end = EmptyOperator(task_id="end")

    start >> dbt_ecl >> end
