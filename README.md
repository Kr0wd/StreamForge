<div align="center">

# StreamForge

**Fault-tolerant real-time ML pipeline: Kafka to PostgreSQL to MLflow, with a dead-letter queue and fail-fast config.**

[![CI](https://img.shields.io/github/actions/workflow/status/Kr0wd/StreamForge/ci.yml?label=CI)](https://github.com/Kr0wd/StreamForge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/tag/Kr0wd/StreamForge?label=release)](https://github.com/Kr0wd/StreamForge/tags)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

![Dashboard](docs/dashboard-desktop.png)

</div>

> Data is simulated, so model quality (ROC AUC about 0.68) reflects that data, not real traffic. There is **no API
> authentication**. `.github/workflows/ci.yml` has run on GitHub (2026-12-04: failure at `a58fd6a`, success at `09fb9a6`) but covers only the offline tests. See [Limitations](docs/REFERENCE.md#limitations).

## Why It Exists

- **Problem:** a streaming ML pipeline loses data or stalls on one malformed event, and silently runs on bad config.
- **Fix:** bad events are parked in `events.dlq` with their reason, and every entry point calls `Settings.validate()` before touching Kafka or Postgres.
- **Result:** offsets and counters commit in the same Postgres transaction as the events, so a restart neither loses nor double-counts messages.

## Architecture

```mermaid
flowchart LR
    SIM["Simulator"] --> RAW[("Kafka events.raw")]
    RAW --> PR["Processor<br/>startup validate()<br/>dedupe, features"]
    PR -->|valid| INF["MLflow champion<br/>online inference"]
    INF --> PG[("PostgreSQL sink<br/>offsets + events, one transaction")]
    PR -->|malformed| DLQ[("Kafka events.dlq")]
    PG --> TR["ml.train<br/>scikit-learn"]
    TR --> REG["MLflow registry<br/>champion alias"]
    REG --> INF
    PG --> AF["Airflow<br/>daily export, weekly retrain, drift"]
    AF --> PQ[("Parquet")]
    PQ --> DK["DuckDB analytics"]
    PQ --> EV["Evidently drift"]
    DK --> API["API stdlib, read-only"]
    EV --> API
    API --> UI["React dashboard"]
```

## Engineering Guarantees

| Area | Guarantee | Where |
|---|---|---|
| Fault isolation | A poison pill or schema-drifted event is parked in `events.dlq` with its reason, never blocking the partition | `processor/` |
| Exactly-once effect | Consumer offsets and counters commit in the same Postgres transaction as the events; dedupe keeps data correct after an offset reset | `processor/`, `sql/` |
| Fail-fast config | `Settings.validate()` rejects placeholder or empty Postgres passwords, bad ports, Kafka addresses and MLflow URIs before any connection | `common/config.py` |
| Safe model rollout | Processor loads the `champion` alias; retraining needs no redeploy, with a local model file fallback | `ml/`, `processor/` |
| Network exposure | Postgres, Kafka, MLflow, Airflow and the API are published on `127.0.0.1` only | `docker-compose.yml` |
| API hardening | Read-only GET, `nosniff`/frame/CSP/no-store headers, generic error messages | `api/server.py` |
| Test split | `-m "not integration"` is the offline CI job. 2026-12-05: 53 passed, 12 deselected (65 collected; 53 static `def test_` in `tests/`, plus 8 in `airflow/tests` that run only in the Airflow container). The 12 Docker-gated integration tests were not run against live services. Frontend: 2 passed (2 `it(`). See [Tests](docs/REFERENCE.md#tests) | `pytest.ini`, `ci.yml` |

## Quick Start

```bash
git clone https://github.com/Kr0wd/StreamForge.git && cd StreamForge
cp .env.example .env && python -m venv .venv && .venv/Scripts/pip install -r requirements.txt   # set POSTGRES_PASSWORD and AIRFLOW_* in .env; Linux/macOS: .venv/bin/pip
docker compose --profile core --profile ml --profile orchestration --profile app up -d --build
```

Dashboard <http://localhost:8000>, Airflow <http://localhost:8080> (user `admin`), MLflow <http://localhost:5000>.
First run: `python -m simulator --count 6000 --seed 7 --rate 0`, then `python -m ml.train`. Offline checks: `make lint`
and `.venv/Scripts/python -m pytest -q -m "not integration"`. Details in [Sample data and first run](docs/REFERENCE.md#sample-data-and-first-run).

## Project Layout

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

## More

[Full reference](docs/REFERENCE.md) (tests, configuration, durability, limitations) · [Study guide](docs/STUDY_GUIDE.md).
Licence: [MIT](LICENSE).
