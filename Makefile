.DEFAULT_GOAL := help
SHELL := /bin/bash

PYTHON  ?= python
MONTH   ?= 2024-01
MONTHS  ?= 2024-01 2024-02 2024-03
SAMPLE  := data/sample/yellow_tripdata_2024-01_sample.parquet
DBT     := cd dbt && dbt
TARGET  ?= dev

.PHONY: help install lint format test demo run backfill dbt-build dbt-docs refresh-zones sample airflow-up airflow-down clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

install: ## Install runtime + dev dependencies into the active virtualenv
	$(PYTHON) -m pip install -r requirements-dev.txt

lint: ## ruff lint + format check
	ruff check .
	ruff format --check .

format: ## Auto-format with ruff
	ruff check --fix .
	ruff format .

test: ## Run the Python unit tests
	$(PYTHON) -m pytest

demo: ## Offline end-to-end run on the committed ~5k-row sample (no download)
	$(PYTHON) -m pipeline.run --month 2024-01 --source-file $(SAMPLE) --dbt-target $(TARGET)

run: ## Full pipeline for one real month: make run MONTH=2024-01
	$(PYTHON) -m pipeline.run --month $(MONTH) --dbt-target $(TARGET)

backfill: ## Several months: make backfill MONTHS="2024-01 2024-02"
	$(PYTHON) -m pipeline.run $(foreach m,$(MONTHS),--month $(m)) --dbt-target $(TARGET)

dbt-build: ## dbt seed + build (all models and tests) against the existing warehouse
	$(DBT) seed --profiles-dir . --target $(TARGET) && dbt build --profiles-dir . --target $(TARGET)

dbt-docs: ## Generate and serve dbt docs on http://localhost:8081
	$(DBT) docs generate --profiles-dir . --target $(TARGET) && dbt docs serve --profiles-dir . --port 8081

refresh-zones: ## Re-download the TLC taxi zone lookup into the dbt seed
	$(PYTHON) -c "from pathlib import Path; from pipeline.extract import download_zone_lookup; download_zone_lookup(Path('dbt/seeds/taxi_zone_lookup.csv'))"

sample: ## Rebuild the committed CI sample from a landed month (needs data/landing/...2024-01.parquet)
	$(PYTHON) scripts/make_sample.py data/landing/yellow_tripdata_2024-01.parquet $(SAMPLE) --rows 5000

airflow-up: ## Build and start Airflow (UI: http://localhost:8080, airflow/airflow)
	AIRFLOW_UID=$$(id -u) docker compose up -d --build

airflow-down: ## Stop Airflow
	docker compose down

clean: ## Remove local warehouse, landed files, reports and dbt artifacts
	rm -rf data/landing data/warehouse reports dbt/target dbt/logs dbt/dbt_packages .pytest_cache .ruff_cache
