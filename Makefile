# One command for everything:  make all
# (creates .venv, generates 1M orders, back-fills + runs 7 daily increments
#  through Dagster, renders the charts, then runs every test)

PYTHON ?= python3
ORDERS ?= 1000000
VENV   := .venv
BIN    := $(VENV)/bin
STAMP  := $(VENV)/.installed

export DAGSTER_HOME := $(CURDIR)/dagster_home

.PHONY: all install demo generate run charts test test-fast test-e2e lint ui docs ci clean help

all: install demo test ## install, run the full pipeline on $(ORDERS) orders, run all tests

$(STAMP): requirements.txt pyproject.toml
	$(PYTHON) -m venv $(VENV)
	$(BIN)/python -m pip install --quiet --upgrade pip
	$(BIN)/python -m pip install --quiet -r requirements.txt
	$(BIN)/python -m pip install --quiet --no-deps -e .
	touch $(STAMP)

install: $(STAMP) ## create the virtualenv with pinned dependencies

demo: install ## generate data, back-fill, run 7 daily increments, write docs/benchmark.json + charts
	$(BIN)/ecom demo --orders $(ORDERS)

generate: install ## only generate the landing files
	$(BIN)/ecom generate --orders $(ORDERS)

run: install ## one pipeline run over whatever has landed (incremental)
	$(BIN)/ecom run

charts: install ## re-render charts from the warehouse
	$(BIN)/ecom charts

test: install ## all tests (unit + end-to-end)
	$(BIN)/pytest -q

test-fast: install ## unit tests only
	$(BIN)/pytest -q -m "not e2e"

test-e2e: install ## end-to-end pipeline tests only
	$(BIN)/pytest -q -m e2e

lint: install ## ruff lint + format check
	$(BIN)/ruff check src tests
	$(BIN)/ruff format --check src tests

ui: install ## Dagster UI on http://localhost:3000
	$(BIN)/dagster dev -m ecom.definitions

docs: install ## dbt docs (lineage graph) on http://localhost:8080
	cd dbt && ECOM_DUCKDB_PATH=$(CURDIR)/data/warehouse/ecom.duckdb ../$(BIN)/dbt docs generate
	cd dbt && ../$(BIN)/dbt docs serve --port 8080

ci: export ECOM_DATA_DIR = $(CURDIR)/data/ci
ci: export ECOM_CHARTS_DIR = $(CURDIR)/data/ci/report/images
ci: install lint ## what GitHub Actions runs: small sample, all tests
	$(BIN)/ecom demo --orders 20000 --daily-runs 3
	$(BIN)/pytest -q

clean: ## remove generated data, warehouse and dbt/Dagster artifacts
	rm -rf data dbt/target dbt/logs
	find dagster_home -mindepth 1 ! -name dagster.yaml -exec rm -rf {} +

help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'
