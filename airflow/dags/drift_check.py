"""Runs whenever export_parquet publishes a validated snapshot. The task fails when drift is detected."""
from datetime import datetime

from _common import DEFAULT_ARGS, PARQUET, PARQUET_DIR, app_cmd
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="drift_check",
    schedule=[PARQUET],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["streamforge", "monitoring"],
) as dag:
    # retries=0: exit code 1 means "drift detected" (deterministic), so rerunning would only repeat it.
    BashOperator(task_id="check_drift", bash_command=app_cmd(f"monitoring.drift --dir {PARQUET_DIR}"), retries=0)
