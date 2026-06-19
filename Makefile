# Хелпер для ECL/МСФО9 dbt-проекта. Использование: make <цель>
DT ?= 2025-08-31
SCALE ?= dev
DBT = /opt/dbt-venv/bin/dbt
EXEC = docker compose exec -T airflow-scheduler bash -c
DBTC = cd /opt/airflow/dbt &&
# upstream-манифест домена flights (dbt-Mesh) — источник для запиненной копии
UPSTREAM_FLIGHTS ?= ../../data-platform/dbt/target/manifest.json

.PHONY: help up down gen deps seed refdata snapshot build run test docs trigger logs psql clean refresh-upstream scen-setup scen-run snapshot-metrics log-run build-methodology-image

help:                ## список целей
	@grep -E '^[a-z].*:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t— /'

up:                  ## собрать образ и поднять стек
	chmod -R 777 airflow/logs dbt || true
	docker compose up -d --build

down:                ## остановить стек
	docker compose down

gen:                 ## сгенерировать синтетику (SCALE=dev|full)
	docker compose exec -T airflow-scheduler python /opt/airflow/data_gen/generate.py --scale $(SCALE)

deps:                ## dbt deps
	$(EXEC) "$(DBTC) $(DBT) deps"

seed:                ## загрузить справочники (seeds)
	$(EXEC) "$(DBTC) $(DBT) seed"

refdata:             ## загрузить справочники rdmmesh в ecl__stg, пересобрать модели + SCD2
	$(EXEC) "python /opt/airflow/dbt/rdm/load_refdata.py"
	$(EXEC) "$(DBTC) $(DBT) run --select staging.rdm"
	$(EXEC) "$(DBTC) $(DBT) snapshot --select tag:rdm"

snapshot:            ## SCD2-снапшоты источников
	$(EXEC) "$(DBTC) $(DBT) snapshot"

build:               ## полный прогон (seeds+snapshots+models+tests) на DT
	$(EXEC) "$(DBTC) $(DBT) build --vars '{report_dt: $(DT)}'"

run:                 ## только модели на DT
	$(EXEC) "$(DBTC) $(DBT) run --vars '{report_dt: $(DT)}'"

test:                ## только тесты на DT
	$(EXEC) "$(DBTC) $(DBT) test --vars '{report_dt: $(DT)}'"

docs:                ## сгенерировать dbt docs
	$(EXEC) "$(DBTC) $(DBT) docs generate --vars '{report_dt: $(DT)}'"

trigger:             ## запустить Airflow-DAG на DT
	docker compose exec -T airflow-scheduler airflow dags trigger ecl__0rchestrator --conf '{"report_dt": "$(DT)"}'

refresh-upstream:    ## обновить запиненный upstream-манифест flights (dbt-Mesh / dbt-loom)
	cp $(UPSTREAM_FLIGHTS) dbt/upstream/flights/manifest.json
	@echo "upstream flights manifest обновлён из $(UPSTREAM_FLIGHTS)"

scen-setup:          ## завести учётку/схемы сценарных расчётов (ta__ecl_scen, ecl__scen, ecl__hist) на поднятой БД
	docker compose exec -T postgres psql -U ecl -d ecl -v ON_ERROR_STOP=1 < postgres/initdb/02_scen_role.sql
	docker compose exec -T postgres psql -U ecl -d ecl -v ON_ERROR_STOP=1 < postgres/initdb/03_hist_schema.sql
	docker compose exec -T postgres psql -U ecl -d ecl -v ON_ERROR_STOP=1 < postgres/initdb/04_audit.sql

scen-run:            ## сценарный прогон метрик в ecl__scen на DT (--target scen --select staging marts)
	$(EXEC) "$(DBTC) $(DBT) run --target scen --select staging marts --vars '{report_dt: $(DT)}'"

VERSION ?= ifrs9-v1.0
build-methodology-image: ## собрать иммутабельный образ версии методики (VERSION=ifrs9-v1.0)
	docker build -f Dockerfile.methodology -t ecl-dbt:$(VERSION) .

snapshot-metrics:    ## SCD2-история метрик в ecl__hist (после построения мартов)
	$(EXEC) "$(DBTC) $(DBT) snapshot --select tag:metric_history"

# Реестр прогонов: оркестратор вызывает после dbt. METH/TAG/SHA/DBTV — координаты версии методики.
CMD ?= run
METH ?= dev
TAG ?=
SHA ?=
DBTV ?=
log-run:             ## записать прогон в ecl__audit.run_ledger (после прод dbt run/build на DT)
	docker compose exec -T postgres psql -U ecl -d ecl -v ON_ERROR_STOP=1 \
	  -v cmd="$(CMD)" -v tgt=dev -v dt="$(DT)" -v meth="$(METH)" -v tag="$(TAG)" -v sha="$(SHA)" -v dbtv="$(DBTV)" \
	  < postgres/log_run.sql

psql:                ## psql к хранилищу
	docker exec -it ecl_postgres psql -U ecl -d ecl

clean:               ## снести стек и тома
	docker compose down -v
