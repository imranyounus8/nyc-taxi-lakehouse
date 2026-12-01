"""Monthly NYC taxi lakehouse DAG: download -> bronze -> silver -> data_quality_check -> gold -> load_postgres.

* Scheduled @monthly from 2023-01 with catchup=True, so enabling it backfills every 2023 month.
* max_active_runs=1 + pool-free LocalExecutor parallelism=1 keeps one Spark JVM at a time (8 GB laptops).
* Retries use exponential backoff (2 min, 4 min, 8 min ... capped at 30 min).
* data_quality_check fails the run when the month's rejection rate exceeds the Airflow Variable
  ``dq_max_rejection_rate`` (default 0.05), so bad data never reaches gold or PostgreSQL.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("TAXI_PROJECT_DIR", "/opt/project")
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"
PIPELINE = f"python -m taxi_lakehouse.jobs.run_pipeline --months {MONTH} --layer"

default_args = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="nyc_taxi_lakehouse",
    description="NYC TLC yellow-taxi medallion pipeline (Delta Lake -> PostgreSQL)",
    schedule="@monthly",
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 12, 31),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "spark", "delta"],
) as dag:

    def task(task_id: str, command: str, **kwargs: object) -> BashOperator:
        return BashOperator(task_id=task_id, bash_command=command, cwd=PROJECT_DIR, **kwargs)

    download = task(
        "download",
        "python scripts/download_data.py --year {{ data_interval_start.year }} "
        "--months {{ data_interval_start.month }}",
    )
    bronze = task("bronze", f"{PIPELINE} bronze")
    silver = task("silver", f"{PIPELINE} silver")
    data_quality_check = task(
        "data_quality_check",
        f"{PIPELINE} dq_check",
        env={"DQ_MAX_REJECTION_RATE": "{{ var.value.get('dq_max_rejection_rate', '0.05') }}"},
        append_env=True,
        retries=0,  # a DQ breach is deterministic: retrying will not fix the data
    )
    gold = task("gold", f"{PIPELINE} gold")
    load_postgres = task("load_postgres", f"{PIPELINE} load")

    download >> bronze >> silver >> data_quality_check >> gold >> load_postgres
