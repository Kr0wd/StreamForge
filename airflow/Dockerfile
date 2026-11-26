# Airflow runs in its own interpreter. The project (analytics, ml, monitoring) runs in a SEPARATE venv,
# so its dependencies (duckdb, scikit-learn, mlflow, ...) can never conflict with Airflow's pins.
# Build context is the repo root (docker-compose.yml), only requirements.txt is copied in.
FROM apache/airflow:2.10.3-python3.11
COPY requirements.txt /tmp/app-requirements.txt
RUN python -m venv /home/airflow/app-venv \
 && /home/airflow/app-venv/bin/pip install --no-cache-dir -r /tmp/app-requirements.txt \
 && pip install --no-cache-dir pytest==8.3.3
