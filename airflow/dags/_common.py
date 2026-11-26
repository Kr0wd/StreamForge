"""Shared by the DAGs. DAG files import only Airflow: project code runs in the isolated app venv."""
from datetime import timedelta

from airflow.datasets import Dataset

APP_DIR = "/opt/streamforge"                 # repo, mounted read-only (compose)
APP_PY = "/home/airflow/app-venv/bin/python"  # separate interpreter holding the project's dependencies
PARQUET_DIR = "data/parquet"                 # relative to APP_DIR; matches the CLI default
PARQUET = Dataset(f"file://{APP_DIR}/{PARQUET_DIR}")  # produced by export_parquet, triggers drift_check

DEFAULT_ARGS = {
    "owner": "streamforge",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
}


def app_cmd(module_and_args: str) -> str:
    """Run an existing project module (config comes from the container env, same names as .env)."""
    return f"cd {APP_DIR} && {APP_PY} -m {module_and_args}"
