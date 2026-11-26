"""Run inside the Airflow container (Airflow is deliberately NOT installed in the project venv):

  docker compose --profile orchestration run --rm --no-deps airflow-webserver python -m pytest -q /opt/airflow/tests
"""
import importlib.util
import os
import re
import subprocess

import pytest
from airflow.datasets import Dataset
from airflow.models import DagBag

APP_DIR, APP_PY = "/opt/streamforge", "/home/airflow/app-venv/bin/python"
DAGS = {"export_parquet", "train_model", "drift_check"}


@pytest.fixture(scope="module")
def bag():
    return DagBag(dag_folder="/opt/airflow/dags", include_examples=False)


def test_dags_parse_without_errors(bag):
    assert bag.import_errors == {}
    assert set(bag.dag_ids) == DAGS


def test_schedules(bag):
    assert bag.get_dag("export_parquet").schedule_interval == "@daily"
    assert bag.get_dag("train_model").schedule_interval == "@weekly"
    # drift_check is not time-based: it runs when export_parquet publishes a validated snapshot
    assert bag.get_dag("drift_check").timetable.dataset_condition.objects == [Dataset(f"file://{APP_DIR}/data/parquet")]


def test_task_dependencies(bag):
    e = bag.get_dag("export_parquet")
    assert e.task_ids == ["export_parquet", "validate_export"]
    assert e.get_task("export_parquet").downstream_task_ids == {"validate_export"}
    t = bag.get_dag("train_model")
    assert t.get_task("train_and_register").downstream_task_ids == {"verify_champion_loads"}
    assert bag.get_dag("drift_check").task_ids == ["check_drift"]


def test_dataset_producer_matches_consumer(bag):
    produced = bag.get_dag("export_parquet").get_task("validate_export").outlets
    assert produced == [Dataset(f"file://{APP_DIR}/data/parquet")]  # only the validated snapshot is published
    assert not bag.get_dag("export_parquet").get_task("export_parquet").outlets


def test_retries_and_limits(bag):
    for dag_id in ("export_parquet", "train_model"):
        for task in bag.get_dag(dag_id).tasks:
            assert task.retries == 2 and task.retry_exponential_backoff and task.execution_timeout
    assert bag.get_dag("drift_check").get_task("check_drift").retries == 0  # drift is deterministic: no retry
    assert all(d.catchup is False and d.max_active_runs == 1 for d in bag.dags.values())


def test_tasks_run_existing_project_modules_in_app_venv(bag):
    modules = {"analytics": "analytics/__main__.py", "ml.train": "ml/train.py", "monitoring.drift": "monitoring/drift.py"}
    seen = set()
    for dag in bag.dags.values():
        for task in dag.tasks:
            cmd = task.bash_command
            assert cmd.startswith(f"cd {APP_DIR} && {APP_PY} "), cmd  # project code never runs in Airflow's interpreter
            m = re.search(r" -m ([\w.]+)", cmd)
            if m:
                seen.add(m.group(1))
                assert os.path.exists(f"{APP_DIR}/{modules[m.group(1)]}")
    assert seen == set(modules)


def test_project_imports_in_app_venv():
    out = subprocess.run([APP_PY, "-c", "import common.config, analytics.export, analytics.queries, ml.train, "
                          "ml.inference, monitoring.drift"], cwd=APP_DIR, capture_output=True, text=True)
    assert out.returncode == 0, out.stderr


@pytest.mark.parametrize("pkg", ["duckdb", "sklearn", "mlflow", "confluent_kafka", "psycopg"])
def test_airflow_interpreter_is_free_of_project_dependencies(pkg):
    assert importlib.util.find_spec(pkg) is None
