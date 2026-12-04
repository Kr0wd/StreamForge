# StreamForge study guide (AI Engineer interview prep)

Line numbers match the code at the time of writing; re-check with `git grep` if files have moved.

## 1. How an event travels

1. **Produce.** The simulator publishes JSON website events (page views, add-to-cart, purchase) to Kafka topic `events.raw`.
2. **Startup check.** Before connecting to anything, the processor calls `Settings.validate()`. Bad config (placeholder password,
   malformed endpoint) ends the process with a clear message instead of failing mysteriously later.
3. **Schema validation.** Each message goes through `classify()`, which uses the pydantic `Event` model. It returns either an event
   or a rejection reason (bad JSON, missing field, wrong type).
4. **Dead-letter queue.** Rejects are published to `events.dlq` with the reason, and flushed *before* the database write. A crash can
   therefore replay a batch's rejects, but never lose them (at-least-once).
5. **Postgres.** Valid events are inserted with `ON CONFLICT (event_id) DO NOTHING`, which drops duplicates. Session features are
   recomputed from the table, so replays and out-of-order arrival stay correct.
6. **MLflow inference.** For the sessions in the batch, the loaded model scores any that reached the prediction point. The
   `champion` alias in the MLflow registry decides which version; if MLflow is unreachable it falls back to a local file, and if that
   is missing inference is simply off.
7. **One transaction.** Events, features, predictions, counters and the Kafka offset commit together in Postgres. That makes the
   database state exactly-once across crashes. Kafka consumer-group commits are not used.

Check: sent = stored + duplicates + rejected (`reconcile()`).

## 2. Tour of the 5 core files

| File | Look at | What to say |
|---|---|---|
| `common/config.py:12` | `Settings`, `problems()` at :25, `validate()` at :38 | Frozen settings from env vars; fail-fast validation. |
| `common/schemas.py:22` | `parse_event()` | The schema gate; drift and garbage fail here. |
| `processor/processor.py:48` | `classify()` | Turns a raw message into event or reject reason. |
| `processor/processor.py:80` / `:124` | `_send_dlq()`, `run()` | DLQ before commit; the batch loop; scoring in the same transaction at :104. |
| `ml/inference.py:66` | `load_model()` | Registry `champion` -> local file -> off; `predict_sessions()` at :51. |

Supporting: `processor/__main__.py:15` (validate before connect), `ml/train.py:69` (approval gate before promotion),
`docker-compose.yml` (loopback ports), `pytest.ini` + `tests/conftest.py:40` (integration marker).

## 3. 60-second pitch

"StreamForge is a real-time ML pipeline. Events land in Kafka, a processor validates them against a schema, and anything
malformed goes to a dead-letter topic with a reason, so one bad message never stalls the stream. Good events are deduplicated
into Postgres, and a model loaded from the MLflow registry's `champion` alias scores each session in the same transaction, so
data and predictions never disagree. Training promotes a model only if it beats a baseline, which means retraining is safe
without redeploying the processor. Config is validated at startup, services bind to localhost, and CI runs the offline tests
separately from the Docker ones."

## 4. Likely questions

1. **Why a DLQ instead of dropping or crashing?** Dropping hides schema drift. Crashing lets one poison pill block the
   partition. A DLQ keeps the stream moving and keeps the evidence, with a reason, for replay or alerting.
2. **How do you avoid training/serving skew?** Training and serving share `ml/features.py`, and the processor stamps each
   prediction with its model version, so scores trace to a model.
3. **How do you ship a new model safely?** Train, log to MLflow, and promote the `champion` alias only if it passes the
   baseline gate. The processor picks it up on its next load, and rollback means moving the alias back.
4. **What delivery guarantee do you have?** Exactly-once for Postgres state (offset and data in one transaction);
   at-least-once for the DLQ. The trade-off is one processor instance per topic.
5. **How do you test a pipeline that needs Kafka and Postgres?** Tag service-backed tests `integration`; CI runs
   `pytest -m "not integration"` offline, and the full suite runs against Docker.

## 5. Honest limits (say these before they ask)

Single processor instance (manual partition assignment), no Schema Registry, no TLS, and models reload only at processor start.
