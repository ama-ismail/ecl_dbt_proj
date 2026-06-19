"""
ECL — ежедневная синхронизация справочников из rdmmesh (прямая загрузка + SCD2).

Раз в сутки утром (по умолчанию 05:00) забирает опубликованные версии справочников из
HTTP-API rdmmesh и грузит их НАПРЯМУЮ в схему ecl__stg (минуя seed-CSV и dbt seed), затем
прогоняет dbt snapshot — он ведёт SCD2-историю по этим таблицам.

Три шага:
  load_refdata  -> rdm/load_refdata.py: тянет включённые в rdm/refdata_sources.yml справочники
                   (format=json-flat) и пишет «текущее состояние» в ecl__stg.rdm__<file>.
  dbt_run       -> dbt run --select staging.rdm: пересобирает потребляемые модели
                   ecl__stg.r_*/r_coef_* (те, на что ссылаются марты ECL) из свежего landing.
  dbt_snapshot  -> dbt snapshot --select tag:rdm: SCD2-история в ecl__snap.snp_rdm__<file>
                   (новая версия строки при изменении любой колонки; пропавший код закрывается).

Что грузить и слаги domain/codeset — в dbt/rdm/refdata_sources.yml. Доступ к rdmmesh (URL,
токен) — окружение RDM_*; доступ к хранилищу ECL — ECL_DB_* (см. docker-compose.override.yml /
config.env.example). Загрузчик устойчив: недоступный/незаведённый справочник он пропускает,
оставляя его таблицу как есть, поэтому даг безопасно держать включённым заранее.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_EXECUTABLE = "/opt/dbt-venv/bin/dbt"

default_args = {"owner": "ecl", "retries": 1}

with DAG(
    dag_id="rdm__refdata_sync",
    description="Ежедневная прямая загрузка справочников rdmmesh в ecl__stg + SCD2 (dbt snapshot)",
    start_date=datetime(2025, 8, 1),
    schedule="0 5 * * *",  # каждый день в 05:00
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ecl", "rdmmesh", "refdata", "scd2"],
) as dag:

    load_refdata = BashOperator(
        task_id="load_refdata",
        bash_command=f"python {DBT_PROJECT_DIR}/rdm/load_refdata.py",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_EXECUTABLE} run --select staging.rdm --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_EXECUTABLE} snapshot --select tag:rdm --profiles-dir {DBT_PROJECT_DIR}"
        ),
    )

    load_refdata >> dbt_run >> dbt_snapshot
