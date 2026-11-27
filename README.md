# StreamForge

Real-time data engineering and ML platform: simulated website events flow through Kafka into PostgreSQL, feed a
conversion model tracked in MLflow, are exported to Parquet for DuckDB analytics, orchestrated by Airflow, monitored
for drift with Evidently, and shown on a React dashboard.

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
                                                        API (stdlib, read-only) ─► React dashboard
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
<http://localhost:5000>. The API port is published on loopback only.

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
.venv/Scripts/python -m pytest -q          # needs core services up; service-backed tests skip otherwise
python -m scripts.smoke                    # end-to-end check of the RUNNING stack (see below)
cd dashboard && npm ci && npm test         # frontend tests; `npm run build` also type-checks
docker exec -w /opt/streamforge streamforge-airflow-scheduler-1 python -m pytest airflow/tests -q
```

- `tests/test_e2e.py` runs simulator → Kafka → processor → Postgres → train/MLflow → Parquet → Evidently → HTTP API on a
  throwaway database, topics and registry, with seeded data.
- `scripts/smoke.py` publishes a batch to the live stack and checks that the processor accounts for every message
  (as deltas, so existing data is untouched), then that the API and the served dashboard reflect the new Parquet snapshot.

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
- Data is simulated; model quality (ROC AUC ≈ 0.68 on the current registry entry) reflects that data, not real traffic.
- Kafka logs were not persisted before this phase; an older Postgres volume may hold offsets beyond a fresh Kafka log.
  The processor then resets to the start of the topic (dedupe keeps data correct), but `reconcile` totals only hold for
  the lifetime of one Kafka volume.
- Failure paths (stopping Postgres or MLflow mid-DAG) were not exercised.

![Dashboard (mobile)](docs/dashboard-mobile.png)
