"""Daily Postgres -> Parquet snapshot, then a read-back check through the analytics module."""
from datetime import datetime

from _common import DEFAULT_ARGS, PARQUET, PARQUET_DIR, app_cmd
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="export_parquet",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["streamforge", "analytics"],
) as dag:
    export = BashOperator(task_id="export_parquet", bash_command=app_cmd(f"analytics export --out {PARQUET_DIR}"))
    # Fails if the files are missing/corrupt. Only a validated snapshot is published to drift_check.
    validate = BashOperator(task_id="validate_export", bash_command=app_cmd(f"analytics report --dir {PARQUET_DIR}"),
                            outlets=[PARQUET])
    export >> validate
