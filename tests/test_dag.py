"""DAG integrity test - runs only where Airflow is installed (e.g. the Airflow image)."""

import itertools
from pathlib import Path

import pytest

pytest.importorskip("airflow.models", reason="Airflow is not installed")

from airflow.models import DagBag

DAGS_DIR = Path(__file__).resolve().parents[1] / "orchestration" / "dags"


def test_dag_imports_without_errors():
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert bag.import_errors == {}
    dag = bag.get_dag("nyc_taxi_monthly_elt")
    assert dag is not None
    assert dag.max_active_runs == 1
    expected = ["wait_for_source", "extract", "load_raw", "dbt_seed", "dbt_run", "dbt_test", "data_quality_report"]
    assert set(dag.task_ids) == set(expected)
    for upstream, downstream in itertools.pairwise(expected):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_month_template_renders_from_data_interval():
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    task = bag.get_dag("nyc_taxi_monthly_elt").get_task("dbt_run")
    assert "--vars" in task.bash_command and "data_interval_start" in task.bash_command
