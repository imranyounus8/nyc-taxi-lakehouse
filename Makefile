PY      ?= .venv/bin/python
MONTHS  ?= 2023-01,2023-02
YEAR    ?= 2023
DL_MONTHS ?= 1-2

.PHONY: setup download run run-month test test-unit lint format benchmark report optimize up down clean

setup:            ## create venv (Python 3.11) and install package + dev tools
	uv venv -p 3.11 .venv || python3.11 -m venv .venv
	uv pip install -p $(PY) -e ".[dev]" || $(PY) -m pip install -e ".[dev]"

download:         ## download trip files (DL_MONTHS=1-12 for the full year)
	$(PY) scripts/download_data.py --year $(YEAR) --months $(DL_MONTHS)

run:              ## bronze -> silver -> dq_check -> gold -> load for MONTHS
	$(PY) -m taxi_lakehouse.jobs.run_pipeline --layer all --months $(MONTHS)

run-month:        ## e.g. make run-month MONTH=2023-03
	$(PY) -m taxi_lakehouse.jobs.run_pipeline --layer all --months $(MONTH)

test:             ## unit + integration tests
	$(PY) -m pytest -q

test-unit:
	$(PY) -m pytest -q -m "not integration"

lint:
	$(PY) -m ruff check src scripts tests dags
	$(PY) -m ruff format --check src scripts tests dags

format:
	$(PY) -m ruff check --fix src scripts tests dags
	$(PY) -m ruff format src scripts tests dags

benchmark:        ## writes benchmarks/results.md
	$(PY) scripts/benchmark.py --months $(MONTHS) --repeats 2

report:           ## EXPLAIN ANALYZE + sample query outputs from PostgreSQL -> docs/
	$(PY) scripts/postgres_report.py

up:
	docker compose up -d --build

down:
	docker compose down

clean:
	rm -rf lakehouse spark-warehouse .pytest_cache
