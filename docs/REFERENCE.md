# StreamForge

Real-time data engineering and ML platform: simulated website events flow through Kafka into PostgreSQL, feed a
conversion model tracked in MLflow, are exported to Parquet for DuckDB analytics, orchestrated by Airflow, monitored
for drift with Evidently, and shown on a React dashboard.

> **Problem:** a fault-tolerant, real-time ML feature and inference pipeline (`Kafka -> PostgreSQL -> MLflow`) where bad
> events are isolated in a Dead-Letter Queue and misconfiguration is rejected at startup. New to the code? See the
> [study guide](docs/STUDY_GUIDE.md).

```mermaid
flowchart LR
    P[Producer / simulator] --> RAW[(Kafka events.raw)]
    RAW --> PR["Processor<br/>startup validate()"]
    PR -->|valid| ML[MLflow champion scoring]
    ML --> PG[(PostgreSQL sink)]
    PR -->|malformed| DLQ[(Kafka events.dlq)]
```

### Key AI Engineering Decisions

| Decision | Why it matters |
|---|---|
| MLflow model registry (`champion` alias) | Processor loads whichever version training approved; retraining never needs a processor redeploy, and it falls back to a local model file. |
| `events.dlq` isolation | A poison pill or schema-drifted event is parked with its reason instead of blocking the partition or being silently dropped. |
| Fail-fast `Settings.validate()` | Placeholder secrets or malformed endpoints stop the process before it touches Kafka or Postgres. |
| `127.0.0.1` loopback ports | Postgres, Kafka, MLflow, Airflow and the API are not reachable from other machines by default. |
| `@pytest.mark.integration` | Service-backed tests are tagged, so the offline CI job runs `-m "not integration"` and stays fast and deterministic. |

![Dashboard (desktop)](docs/dashboard-desktop.png)

## Architecture

```
simulator ──► Kafka events.raw ──► processor ──► PostgreSQL ──► train (scikit-learn) ──► MLflow registry
                   │ rejects            │ dedupe, features,         │                        │ champion alias
                   ▼                    │ online inference ◄────────┼────────────────────────┘
              events.dlq                └──────────────────────────►│
                                                                    ▼
                    Airflow (daily export, weekly retrain, drift) ► Parquet ─► DuckDB analytics
                                                                    │              │
                                                      Evidently drift ◄────────────┤
                                                                    ▼              ▼
                                                        API (stdlib ThreadingHTTPServer, read-only) ─► React dashboard
```

| Piece | Where | Compose profile |
|---|---|---|
| Kafka (KRaft) + PostgreSQL | `docker-compose.yml`, `sql/` | `core` |
| MLflow tracking + registry | `ml/`, compose `mlflow` | `ml` |
| Airflow (LocalExecutor) DAGs | `airflow/dags/` | `orchestration` |
| Processor, API + dashboard | `processor/`, `api/`, `dashboard/`, `Dockerfile` | `app` |
| Simulator, analytics, drift (CLIs) | `simulator/`, `analytics/`, `monitoring/` | host |

## Setup

Requirements: Docker, Python 3.11, Node 22 (only to develop the dashboard).

```bash
cp .env.example .env            # set POSTGRES_PASSWORD and the AIRFLOW_* secrets; compose refuses to start without them
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt   # Linux/macOS: .venv/bin/pip
docker compose --profile core --profile ml --profile orchestration --profile app up -d --build
```

`.env` holds `localhost` hosts for host-side CLIs; the containers get service names from `docker-compose.yml`.
Open the dashboard at <http://localhost:8000>, Airflow at <http://localhost:8080> (user `admin`), MLflow at
<http://localhost:5000>. Every published host port (Postgres, Kafka, MLflow, Airflow, API) is bound to `127.0.0.1`, so nothing
is reachable from other machines by default; edit the `ports:` entries in `docker-compose.yml` to change that deliberately.

## Sample data and first run

```bash
python -m simulator --count 6000 --seed 7 --rate 0      # publish events (add --drift for shifted traffic)
python -m ml.train                                      # train, log to MLflow, promote champion if it beats baseline
python -m analytics export                              # Postgres -> data/parquet (Airflow does this daily)
python -m analytics report                              # funnel / hourly / conversion tables in the terminal
python -m monitoring.drift                              # Evidently drift check, exit 1 on drift
```

The processor container consumes `events.raw` continuously. To (re)load a freshly trained champion, restart it:
`docker compose --profile app restart processor`.

## Tests

```bash
make lint                                  # ruff, rules E9 and F (syntax errors, pyflakes; what CI runs)
.venv/Scripts/python -m pytest -q -m "not integration"  # OFFLINE: no Docker needed (what CI runs)
.venv/Scripts/python -m pytest -q          # everything; needs `docker compose --profile core up -d`, service-backed tests skip otherwise
.venv/Scripts/python -m pytest -q -m integration   # only the service-backed tests (marker `integration`)
python -m scripts.smoke                    # end-to-end check of the RUNNING stack (see below)
cd dashboard && npm ci && npm test         # frontend tests; `npm run build` also type-checks
docker exec -w /opt/streamforge streamforge-airflow-scheduler-1 python -m pytest airflow/tests -q
```

- **Verified 2026-12-05 (local, Windows, Docker not running):** `make lint` passes; `pytest -m "not integration"` = 53 passed, 12 deselected (65 collected). Frontend `npm test` = 2 passed (1 file).
  The 12 `integration` tests were NOT run against live services in this check (they need Kafka and Postgres from `docker compose`).
- **Static count vs runner total.** `tests/` has 53 `def test_` functions; 3 of them are parametrized, so pytest collects 65 items, of which 12 carry the `integration` marker (deselected offline). `airflow/tests/` adds 8 `def test_` that are outside `testpaths` and run only inside the Airflow container (not run here). The dashboard has 2 `it(`.
- `.github/workflows/ci.yml` runs `make lint` and the offline pair. Per the public Actions API (checked 2026-12-05) it ran on push on 2026-12-04: a failure at `a58fd6a` and a success at `09fb9a6` (each run is listed twice). It does not run the integration tests, the dashboard tests, the Airflow tests or any Docker job.
- Entry points (`processor`, `analytics export`, `ml.train`, `scripts.smoke`, the API) call `Settings.validate()` first and exit before
  touching Kafka or Postgres on a placeholder password or malformed endpoint (`tests/test_startup_validation.py`). The simulator does not (it only needs Kafka).
- `tests/test_e2e.py` runs simulator → Kafka → processor → Postgres → train/MLflow → Parquet → Evidently → HTTP API on a
  throwaway database, topics and registry, with seeded data.
- `scripts/smoke.py` publishes a batch to the live stack and checks that the processor accounts for every message
  (as deltas, so existing data is untouched), then that the API and the served dashboard reflect the new Parquet snapshot.

## Verified Offline ML & Drift Evaluation

Reproducible, offline, 2026-12-05. No Kafka, Postgres, MLflow or Airflow: the simulator `Generator` produced the events and `ml.train.fit_evaluate` and `monitoring.drift.check` ran on them (the dataset-building step is `ml.train.build_dataset` re-implemented over in-memory events, same logic). Data is **simulated**. Report: [`docs/evals/offline_ml_drift_report.json`](evals/offline_ml_drift_report.json) (run twice in one process with identical output; scikit-learn 1.5.2, Evidently 0.7.23). This is not the Docker pipeline and is not a substitute for it.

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

## Configuration and security defaults

- Secrets come only from `.env` / the environment. Compose uses `${VAR:?}` so missing secrets fail at `up`, and
  `api` refuses to start with the `change_me` placeholder, a malformed port, Kafka address or MLflow URI.
- The API is read-only (GET), binds `127.0.0.1` by default, is published on loopback by compose, sends
  `nosniff`/frame/CSP/no-store headers, and returns generic error messages (details go to its log).
- **There is no authentication.** Do not expose port 8000 beyond localhost without a reverse proxy that adds it.

## Durability

Named volumes keep Postgres, Kafka logs, MLflow and Airflow state across `down`/`up` and container restarts
(`docker compose ... down` keeps them; `down -v` deletes them). Consumer offsets and counters are committed in the same
Postgres transaction as the events, so a restart neither loses nor double-counts messages.

## Limitations

- Single node, single broker, replication factor 1; one processor instance per topic (manual partition assignment).
- The dashboard reads the last Parquet snapshot, so analytics, segments and drift are as fresh as the last export
  (daily DAG). It loads once; there is no auto-refresh or date picker (the API accepts `start`/`end`).
- No API authentication or TLS (see above). The Airflow image rebuild is slow because it installs Evidently.
- Data is simulated; model quality (ROC AUC about 0.68 to 0.69 in the registry entry and in the offline evaluation below) reflects that data, not real traffic.
- Kafka logs were not persisted before this phase; an older Postgres volume may hold offsets beyond a fresh Kafka log.
  The processor then resets to the start of the topic (dedupe keeps data correct), but `reconcile` totals only hold for
  the lifetime of one Kafka volume.
- Failure paths (stopping Postgres or MLflow mid-DAG) were not exercised.

![Dashboard (mobile)](docs/dashboard-mobile.png)
