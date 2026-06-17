"""
ECL/МСФО9 — сценарный оркестратор (воспроизведение прошлых расчётов / what-if).

ОТДЕЛЬНЫЙ on-demand DAG, НЕ Cosmos-узел-на-модель: исторический расчёт крутит произвольную
версию методики (git-тег), у которой свой манифест — поэтому coarse-grained (вся логика в
scen_reproduce.py). Запуск из основного ecl__0rchestrator не предусмотрен (изоляция).

Вся «магия» в data_gen/scen_reproduce.py (под учёткой ta__ecl_scen, схема ecl__scen):
  resolve тег/K/golden из реестра+run_ledger -> git clone тега -> seed предыдущих срезов
  as-of K из ecl__hist.snp_f_* -> dbt run --target scen --select staging marts -> reconcile
  c golden в пределах допуска. Прод (ecl__calc) read-only — не трогается.

Запуск: Trigger DAG w/ config -> report_dt (+ опц. methodology_version, tolerance).
Историческая версия требует смонтированного репо (.:/opt/airflow/repo:ro) — см. docker-compose.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

REPRODUCE = "/opt/airflow/data_gen/scen_reproduce.py"

default_args = {"owner": "daurena2609", "retries": 0}

with DAG(
    dag_id="ecl__scen_orchestrator",
    description="Сценарный расчёт: воспроизведение прошлого расчёта резервов (scen, coarse-grained)",
    start_date=datetime(2025, 8, 1),
    schedule=None,                       # только по требованию (аудит/what-if)
    catchup=False,
    default_args=default_args,
    tags=["ecl", "credit_risk", "scen", "reproduce"],
    params={
        "report_dt": Param(
            default=(datetime.today() - timedelta(days=1)).strftime("%Y-%m-%d"),
            type="string", format="date",
            description="Отчётная дата воспроизводимого расчёта (одна дата)",
        ),
        "methodology_version": Param(
            default="", type="string",
            description="git-тег версии методики (пусто = взять из реестра по report_dt)",
        ),
        "tolerance": Param(
            default=0.01, type="number",
            description="Допуск относительного отклонения от golden (0.01 = 1%)",
        ),
    },
) as dag:

    # coarse-grained: один таск со всей логикой воспроизведения; падает (exit 1) при расхождении вне допуска
    reproduce = BashOperator(
        task_id="reproduce",
        bash_command=(
            f"python {REPRODUCE} "
            "--report-dt {{ params.report_dt }} "
            "--methodology-version '{{ params.methodology_version }}' "
            "--tolerance {{ params.tolerance }}"
        ),
    )
