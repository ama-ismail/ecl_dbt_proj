# Образ Airflow с dbt-postgres, astronomer-cosmos и dbt-пакетами.
# dbt ставится в отдельный venv (/opt/dbt-venv), чтобы изолировать зависимости от Airflow.
FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential git \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

# dbt в изолированном venv (создаём от root, передаём владение airflow)
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==1.8.9" \
      "dbt-postgres==1.8.2" \
      "dbt-loom==0.9.4" \
 && chown -R airflow:0 /opt/dbt-venv
# dbt-loom — dbt-Mesh плагин (cross-project ref). Ставится в ТОТ ЖЕ venv, что и dbt,
# иначе не подхватится как плагин. Конфиг — dbt/dbt_loom.config.yml, upstream-манифест
# домена flights запинен в dbt/upstream/flights/ (обновление — make refresh-upstream).

USER airflow

# Cosmos + провайдер Postgres в окружение Airflow
RUN pip install --no-cache-dir \
      "astronomer-cosmos==1.8.2" \
      "apache-airflow-providers-postgres>=5.13,<6" \
      "psycopg2-binary>=2.9"

ENV DBT_PROFILES_DIR=/opt/airflow/dbt
ENV PATH="/opt/dbt-venv/bin:${PATH}"
