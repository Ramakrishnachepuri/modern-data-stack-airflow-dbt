"""Monthly ELT of NYC TLC yellow taxi trips: TLC -> DuckDB (raw) -> dbt -> marts.

wait_for_source -> extract -> load_raw -> dbt_seed -> dbt_run -> dbt_test -> data_quality_report

* One DAG run == one month partition. The month comes from the run's data
  interval (``@monthly``: the run for interval 2024-01-01..2024-02-01 processes
  2024-01) or from ``dag_run.conf["month"]`` for ad-hoc reprocessing.
* Every task is idempotent for its month (atomic landing file, partition
  overwrite in raw, delete+insert incremental in dbt), so retries, clears and
  backfills are safe.
* ``max_active_runs=1`` because DuckDB allows a single writer process.

Backfill:  airflow dags backfill -s 2024-01-01 -e 2024-03-31 nyc_taxi_monthly_elt
Ad hoc:    airflow dags trigger nyc_taxi_monthly_elt --conf '{"month": "2024-01"}'
           (a manual trigger without conf processes the latest complete month)
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from pipeline.extract import extract_month, source_available
from pipeline.load import load_month
from pipeline.quality import build_report

DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/project/dbt")
MONTH = "{{ (dag_run.conf or {}).get('month') or data_interval_start.strftime('%Y-%m') }}"
# dbt lives in its own virtualenv inside the image to avoid dependency clashes with Airflow.
DBT_BIN = os.getenv("DBT_BIN", "dbt")
DBT_FLAGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR} --target dev"


def _extract(month: str) -> str:
    return str(extract_month(month))


def _load(month: str, ti) -> int:
    path = ti.xcom_pull(task_ids="extract")
    return load_month(month, path)


def _quality(month: str) -> bool:
    report = build_report(
        month,
        run_results_path=os.path.join(DBT_DIR, "target", "run_results.json"),
        fail_on_error=True,
    )
    return report["passed"]


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="nyc_taxi_monthly_elt",
    description="Monthly NYC TLC yellow taxi ELT into DuckDB with dbt",
    schedule="@monthly",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,  # use `airflow dags backfill` for history; avoids surprise mass-downloads
    max_active_runs=1,
    default_args=default_args,
    tags=["nyc-tlc", "dbt", "duckdb"],
    doc_md=__doc__,
) as dag:
    wait_for_source = PythonSensor(
        task_id="wait_for_source",
        python_callable=source_available,
        op_kwargs={"month": MONTH},
        mode="reschedule",
        poke_interval=timedelta(hours=6).total_seconds(),
        timeout=timedelta(days=75).total_seconds(),
    )

    extract = PythonOperator(
        task_id="extract",
        python_callable=_extract,
        op_kwargs={"month": MONTH},
    )

    load_raw = PythonOperator(task_id="load_raw", python_callable=_load, op_kwargs={"month": MONTH})

    dbt_seed = BashOperator(task_id="dbt_seed", bash_command=f"{DBT_BIN} seed {DBT_FLAGS}")

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f'dbt run {DBT_FLAGS} --vars \'{{"month": "{MONTH}"}}\'',
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f'dbt test {DBT_FLAGS} --vars \'{{"month": "{MONTH}"}}\'',
    )

    data_quality_report = PythonOperator(
        task_id="data_quality_report",
        python_callable=_quality,
        op_kwargs={"month": MONTH},
    )

    wait_for_source >> extract >> load_raw >> dbt_seed >> dbt_run >> dbt_test >> data_quality_report
