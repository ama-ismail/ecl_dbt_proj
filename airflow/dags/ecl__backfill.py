"""
ECL/МСФО9 — backfill-исправление прошлых расчётов в ПРОД (ecl__calc).

On-demand DAG: пересчитывает диапазон отчётных дат [date_from..date_to] ПО ОДНОЙ дате
(вся «магия» в data_gen/backfill.py). Для каждой даты — dbt build --target dev (вкл. source/
metric снапшоты) + log_run. Стратегия check у metric-снапшотов сохраняет оригинал и фиксирует
рестейтмент новой knowledge-версией.

version_policy:
  latest    — развёрнутый код для всех дат (исправление данных / поверх свежей методики);
  pinned    — один тег (pinned_tag) на весь диапазон (новая методика задним числом);
  effective — каждую дату её исторической версией из реестра r_methodology_versions.

Запуск: Trigger DAG w/ config -> date_from, date_to, version_policy, [pinned_tag].
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

default_args = {"owner": "daurena2609", "retries": 0}

with DAG(
    dag_id="ecl__backfill",
    description="Backfill-исправление прошлых расчётов в прод (цикл по датам, version_policy)",
    start_date=datetime(2025, 8, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["ecl", "credit_risk", "backfill"],
    params={
        "date_from": Param(default="2025-08-31", type="string", format="date",
                           description="С отчётной даты (включительно)"),
        "date_to": Param(default=(datetime.today() - timedelta(days=1)).strftime("%Y-%m-%d"),
                         type="string", format="date", description="По отчётную дату (включительно)"),
        "version_policy": Param(default="latest", type="string",
                                enum=["latest", "pinned", "effective"],
                                description="latest | pinned | effective"),
        "pinned_tag": Param(default="", type="string",
                            description="git-тег версии методики при version_policy=pinned"),
    },
) as dag:

    backfill = BashOperator(
        task_id="backfill",
        bash_command=(
            "python /opt/airflow/data_gen/backfill.py "
            "--date-from {{ params.date_from }} --date-to {{ params.date_to }} "
            "--version-policy {{ params.version_policy }} --pinned-tag '{{ params.pinned_tag }}'"
        ),
    )
