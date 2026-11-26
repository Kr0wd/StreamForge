"""Weekly retraining: logs to MLflow, registers a version, promotes it to `champion` if it passes the gate."""
from datetime import datetime

from _common import APP_DIR, APP_PY, DEFAULT_ARGS, app_cmd
from airflow import DAG
from airflow.operators.bash import BashOperator

CHAMPION_LOADS = (
    f"cd {APP_DIR} && {APP_PY} -c \"from common.config import Settings; from ml.inference import Model; "
    "print(Model.from_registry(Settings().mlflow_uri).version)\""
)

with DAG(
    dag_id="train_model",
    schedule="@weekly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["streamforge", "ml"],
) as dag:
    train = BashOperator(task_id="train_and_register", bash_command=app_cmd("ml.train"))
    # The registry must serve a loadable champion afterwards (an unapproved new version leaves the old one).
    verify = BashOperator(task_id="verify_champion_loads", bash_command=CHAMPION_LOADS)
    train >> verify
