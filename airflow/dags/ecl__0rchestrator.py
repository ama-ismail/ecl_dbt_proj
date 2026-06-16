"""
ECL/МСФО9 — управляющий DAG (Airflow + astronomer-cosmos).

Воспроизводит оркестратор оригинала, но вместо 30 даг-метрик разворачивает dbt-граф
через Cosmos: каждый dbt-узел (модель/тест/снапшот) = таска Airflow, линедж виден в UI.

Шаги (как требует постановка):
  1) snapshot  — фиксация нового среза изменяемых источников (SCD2);
  2) Cosmos-граф dbt run + test с прокинутым report_dt (Param);
Параметр report_dt валидируется в диапазоне [2025-08-01, вчера] (как resolve_report_dt оригинала).

Запуск: Trigger DAG w/ config -> выбрать report_dt. Дефолт — вчерашняя дата.

#  >>>>>>>>>>>>>>>>>>>>>>>>>> ТЕПЕРЬ ЧЕРЕЗ WEB IDE )))))))))))))))))))  <<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<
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

# Профиль берём из готового profiles.yml (env-параметризованный)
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
    description="ECL/МСФО9: snapshot + dbt(Cosmos) на выбранную report_dt",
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

    # Шаг 1: SCD2-снапшот источников (фиксация состояния на текущий прогон)
    run_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && {DBT_EXECUTABLE} snapshot "
            f"--vars '{{report_dt: {{{{ params.report_dt }}}}}}'"
        ),
        env={"DBT_PROFILES_DIR": DBT_PROJECT_DIR}, append_env=True,
    )

    # Шаг 2: dbt-граф (seeds -> staging -> intermediate -> marts -> dm_reserves_chk) + тесты.
    # Каждый узел dbt = таска Airflow => линедж модели виден в UI.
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

    end = EmptyOperator(task_id="end_pipeline")

    start >> run_snapshot >> dbt_pipeline >> end
