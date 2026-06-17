"""
ECL/МСФО9 — управляющий DAG (Airflow + astronomer-cosmos).

Cosmos разворачивает весь dbt-граф узлами Airflow в порядке зависимостей:
  source-снапшоты (ecl__snap) -> staging -> марты (ecl__calc) -> metric-снапшоты
  (SCD2-история результата в ecl__hist, snp_f_*) -> тесты.
Порядок гарантируется рёбрами dbt: snp источников идут ДО staging (staging их ref-ит),
а snp_f_* метрик — ПОСЛЕ мартов (они ref-ят марты). Отдельный шаг снапшота не нужен.

После графа log_run пишет координаты прогона в ecl__audit.run_ledger (для воспроизводимости:
версия методики/тег, версии dbt/движка, контрольная сумма резервов).

Параметр report_dt валидируется в диапазоне [2025-08-01, вчера] (как resolve_report_dt оригинала).
Запуск: Trigger DAG w/ config -> report_dt. Дефолт — вчерашняя дата.
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator

from cosmos import (
    DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig, RenderConfig,
)
from cosmos.constants import ExecutionMode, TestBehavior, LoadMode

DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_EXECUTABLE = "/opt/dbt-venv/bin/dbt"

profile_config = ProfileConfig(
    profile_name="ecl",
    target_name="dev",
    profiles_yml_filepath=Path(DBT_PROJECT_DIR) / "profiles.yml",
)

execution_config = ExecutionConfig(
    dbt_executable_path=DBT_EXECUTABLE,
    execution_mode=ExecutionMode.LOCAL,
)

# report_dt прокидывается в каждую dbt-команду как --vars (templated из Param)
operator_args = {
    "vars": '{"report_dt": "{{ params.report_dt }}"}',
    "install_deps": False,
}

default_args = {"owner": "daurena2609", "retries": 0}

with DAG(
    dag_id="ecl__0rchestrator",
    description="ECL/МСФО9: dbt(Cosmos)-граф (снапшоты+марты+история) + log_run на выбранную report_dt",
    start_date=datetime(2025, 8, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["ecl", "credit_risk", "Main DAG", "cosmos", "dbt"],
    params={
        "report_dt": Param(
            default=(datetime.today() - timedelta(days=1)).strftime("%Y-%m-%d"),
            type="string",
            format="date",
            description="Отчётная дата [2025-08-01 .. вчера]",
        )
    },
) as dag:

    start = EmptyOperator(task_id="start_pipeline")

    # Весь dbt-граф: source-снапшоты -> staging -> марты -> metric-снапшоты (ecl__hist) -> тесты.
    # Каждый dbt-узел = таска Airflow (линедж виден в UI). Порядок — по зависимостям dbt.
    dbt_pipeline = DbtTaskGroup(
        group_id="dbt_ecl",
        project_config=ProjectConfig(
            DBT_PROJECT_DIR,
            manifest_path=f"{DBT_PROJECT_DIR}/target/manifest.json",
        ),
        profile_config=profile_config,
        execution_config=execution_config,
        render_config=RenderConfig(
            # читаем готовый manifest.json (без dbt ls при парсинге DAG)
            load_method=LoadMode.DBT_MANIFEST,
            test_behavior=TestBehavior.AFTER_ALL,
            dbt_executable_path=DBT_EXECUTABLE,
        ),
        operator_args=operator_args,
        default_args=default_args,
    )

    # Координаты прогона в ecl__audit.run_ledger (psycopg2 — в airflow-образе нет psql).
    # Если граф (вкл. тесты) упал — таска пропускается, неуспешный прогон не логируется.
    log_run = BashOperator(
        task_id="log_run_ledger",
        bash_command=(
            "python /opt/airflow/data_gen/log_run.py "
            "--report-dt {{ params.report_dt }} --cmd build"
        ),
    )

    end = EmptyOperator(task_id="end_pipeline")

    start >> dbt_pipeline >> log_run >> end
