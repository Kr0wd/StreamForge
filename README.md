<div align="center">

# StreamForge

**A fault-tolerant streaming ML pipeline: Kafka to PostgreSQL to MLflow, with atomic offset commits, a dead-letter queue and fail-fast config. Classical ML (scikit-learn); no LLM is used.**

[Full Technical Reference](docs/REFERENCE.md)

[![CI](https://img.shields.io/github/actions/workflow/status/Kr0wd/StreamForge/ci.yml?label=CI)](https://github.com/Kr0wd/StreamForge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/tag/Kr0wd/StreamForge?label=release)](https://github.com/Kr0wd/StreamForge/tags)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

![Dashboard](docs/dashboard-desktop.png)

</div>

> Data is simulated, so model quality (ROC AUC about 0.68) reflects that data, not real traffic. There is **no API
> authentication**. `.github/workflows/ci.yml` has run on GitHub (2026-12-04: failure at `a58fd6a`, success at `09fb9a6`) but covers only the offline tests. See [Limitations](docs/REFERENCE.md#limitations).

## System Architecture

```mermaid
flowchart LR
    SIM["Event Simulator"] --> RAW[("Kafka KRaft<br/>events.raw, 3 partitions")]
    RAW --> PR["Stateful Consumer (processor)<br/>manual partition assignment<br/>offsets in Postgres, dedupe"]
    PR -->|malformed| DLQ[("Kafka events.dlq")]
    PR -->|"events, session_features, predictions,<br/>consumer_offsets, processing_counts<br/>one transaction"| PG[("PostgreSQL 16")]
    PG --> AF["Airflow DAGs<br/>export_parquet daily<br/>train_model weekly<br/>drift_check on new snapshot"]
    AF -->|"export_parquet"| PQ[("Parquet snapshot")]
    AF -->|"train_model writes models row"| PG
    AF -->|"train_model: register, alias on approval"| REG["MLflow registry<br/>champion alias"]
    REG -->|"loaded at processor start"| PR
    PQ --> EV["Evidently PSI drift_check"]
    PQ --> DK["DuckDB queries"]
    DK --> API["Read-only JSON API<br/>stdlib ThreadingHTTPServer"]
    PG -->|"counts, model metrics"| API
    API --> UI["React dashboard"]
```

`predictions` commit in the processor transaction when a model is loaded; the `models` row is written by `ml.train` via the `train_model` DAG. `drift_check` is triggered by the `export_parquet` dataset.

## Core Engineering Guarantees & Invariants

| Concern | Mechanism | Verified Guarantee |
|---|---|---|
| Atomic delivery | Offsets, counters, events, sessions and predictions commit in one Postgres transaction; `INSERT ... ON CONFLICT (event_id) DO NOTHING` | Restart or replay neither loses nor double-counts. Integration-only (`test_processor.py`: reconcile and resume, rollback on failure, retry without double counting) |
| Fault isolation | Malformed events go to `events.dlq` with a reason, flushed before the transaction (at-least-once for rejects) | Offline: `classify` rejection reasons tested. DLQ end to end is integration-only |
| Accounting | `reconcile` compares Kafka end offsets with stored, duplicate and rejected counts | Integration-only |
| Config and exposure | `Settings.validate()` before any connection; Postgres, Kafka, MLflow, Airflow and API published on `127.0.0.1` | Offline: `test_startup_validation.py`. Loopback binding is configuration in `docker-compose.yml`, not tested |
| Model rollout | Approval gate promotes `champion` only if the model beats the base-rate baseline on average precision and log loss | Offline: gate logic (`test_approval_gate`, registry tests on a local MLflow store) and the eval below |

## Verified Offline ML & Drift Evaluation

Reproducible, offline, 2026-12-05. No Kafka, Postgres, MLflow or Airflow: the simulator `Generator` produced the events and `ml.train.fit_evaluate` and `monitoring.drift.check` ran on them (the dataset-building step is `ml.train.build_dataset` re-implemented over in-memory events, same logic). Data is **simulated**. Report: [`docs/evals/offline_ml_drift_report.json`](docs/evals/offline_ml_drift_report.json) (run twice in one process with identical output; scikit-learn 1.5.2, Evidently 0.7.23). This is not the Docker pipeline and is not a substitute for it.

**Training** (seed 7, 8000 events, 2588 sessions, 1334 modelled at the 3-event prediction point, 16 features, temporal split: earliest 75 percent train, latest 25 percent test, 1000 train / 334 test; test positive rate 0.1287):

| Metric (test split) | LogisticRegression | Base-rate baseline |
|---|---|---|
| ROC AUC | 0.6942 | 0.5 |
| Average precision | 0.3742 | 0.1287 |
| Log loss | 0.3429 | 0.3842 |

The model beats the baseline on average precision and log loss, so the approval gate (`ml.train.approved`) would promote it. The AUC is modest because the simulated signal is weak; it says nothing about real traffic.

**Drift** (Evidently PSI, per column, threshold 0.25, current window = latest 500 sessions, reference = all earlier sessions):

| Scenario | country | device | session_length | Status |
|---|---|---|---|---|
| Control: new batch from the same profile (seed 8) | 0.0147 | 0.0051 | 0.0056 | ok |
| New batch from the simulator DRIFT profile | 0.0039 | 0.4866 | 0.0458 | drift |

Only `device` crosses the threshold under the drift profile (0.4866); `country` and `session_length` stay low. One seed per scenario: this shows the check separates the two simulated cases, not how it behaves on real traffic.

## Tech Stack & Project Layout

| Layer | Technology |
|---|---|
| Streaming | Apache Kafka 3.8.1 (KRaft, single broker), confluent-kafka |
| Storage | PostgreSQL 16, psycopg |
| ML | scikit-learn (LogisticRegression), MLflow 2.17 tracking and registry |
| Orchestration | Airflow 2.10 (LocalExecutor) |
| Analytics and drift | Parquet, DuckDB, Evidently (PSI) |
| API and UI | stdlib `ThreadingHTTPServer`, React |
| Runtime and CI | Docker Compose, pytest, GitHub Actions (offline tests only) |

```text
StreamForge/
├── simulator/    # event generator and Kafka publisher
├── processor/    # consumer: validate, dedupe, features, score, sink, DLQ
├── common/       # config (validate), db, kafka, schemas
├── ml/           # features, train (MLflow), inference
├── analytics/    # Postgres to Parquet export, DuckDB queries
├── monitoring/   # Evidently drift check
├── airflow/      # DAGs (daily export, weekly retrain, drift) and tests
├── api/          # read-only JSON API on stdlib ThreadingHTTPServer
├── dashboard/    # React dashboard
├── sql/          # 001_schema.sql
├── scripts/      # smoke.py (end-to-end), check_services.py
├── tests/        # offline and integration-marked suites
├── docs/         # REFERENCE.md (full README), STUDY_GUIDE.md, screenshots
└── docker-compose.yml  Dockerfile  Makefile  pytest.ini
```

## Quick Start & Verification Commands

```bash
git clone https://github.com/Kr0wd/StreamForge.git && cd StreamForge
cp .env.example .env && python -m venv .venv && .venv/Scripts/pip install -r requirements.txt   # set POSTGRES_PASSWORD and AIRFLOW_* in .env; Linux/macOS: .venv/bin/pip
docker compose --profile core --profile ml --profile orchestration --profile app up -d --build
```

Dashboard <http://localhost:8000>, Airflow <http://localhost:8080> (user `admin`), MLflow <http://localhost:5000>.
First run: `python -m simulator --count 6000 --seed 7 --rate 0`, then `python -m ml.train`. Offline checks: `make lint`
and `.venv/Scripts/python -m pytest -q -m "not integration"`. Details in [Sample data and first run](docs/REFERENCE.md#sample-data-and-first-run).

Reconciled test counts (2026-12-05): `-m "not integration"` gives 53 passed, 12 deselected (65 collected; 53 static `def test_` in `tests/`, plus 8 in `airflow/tests` that run only in the Airflow container). The 12 Docker-gated integration tests were not run against live services. Frontend: 2 passed (2 `it(`). See [Tests](docs/REFERENCE.md#tests).

## Current Scope & Limitations

- Data is simulated; model quality reflects that data, not real traffic.
- Single Kafka broker, replication factor 1.
- One processor instance: manual partition assignment, no consumer group or rebalancing.
- No API authentication or TLS; the API is read-only GET on loopback.
- The model is loaded only at processor start; a new `champion` needs a restart.
- Analytics read a daily Parquet snapshot, not live data.
- The 12 integration tests need Docker services and were not run; CI runs offline tests only.

More in [Limitations](docs/REFERENCE.md#limitations) and the [Study guide](docs/STUDY_GUIDE.md). Licence: [MIT](LICENSE).
