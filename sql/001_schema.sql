-- Idempotent: safe to re-run (also applied by common.db.apply_schema).
CREATE TABLE IF NOT EXISTS events (
    event_id    UUID PRIMARY KEY,            -- dedup key: INSERT ... ON CONFLICT DO NOTHING
    event_type  TEXT        NOT NULL,
    user_id     TEXT        NOT NULL,
    session_id  TEXT        NOT NULL,
    ts          TIMESTAMPTZ NOT NULL,
    page        TEXT        NOT NULL,
    props       JSONB       NOT NULL DEFAULT '{}',
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS events_ts_idx      ON events (ts);
CREATE INDEX IF NOT EXISTS events_session_idx ON events (session_id);

CREATE TABLE IF NOT EXISTS session_features (
    session_id  TEXT PRIMARY KEY,
    user_id     TEXT        NOT NULL,
    event_count INTEGER     NOT NULL DEFAULT 0,
    page_views  INTEGER     NOT NULL DEFAULT 0,
    cart_adds   INTEGER     NOT NULL DEFAULT 0,
    duration_s  DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS predictions (
    id            BIGSERIAL PRIMARY KEY,
    session_id    TEXT        NOT NULL,
    model_version TEXT        NOT NULL,
    score         DOUBLE PRECISION NOT NULL CHECK (score BETWEEN 0 AND 1),
    predicted_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS predictions_session_idx ON predictions (session_id);

-- Phase 3: offsets and counters are committed in the same transaction as the events they cover,
-- so a crash/restart can neither lose nor double-count messages.
CREATE TABLE IF NOT EXISTS consumer_offsets (
    topic       TEXT   NOT NULL,
    partition   INT    NOT NULL,
    next_offset BIGINT NOT NULL,
    PRIMARY KEY (topic, partition)
);

CREATE TABLE IF NOT EXISTS processing_counts (
    topic TEXT   NOT NULL,
    kind  TEXT   NOT NULL CHECK (kind IN ('stored', 'duplicate', 'rejected')),
    n     BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (topic, kind)
);

-- Phase 4: model registry (one row per trained model) + one prediction per session per model.
CREATE TABLE IF NOT EXISTS models (
    version       TEXT PRIMARY KEY,
    trained_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    feature_names JSONB NOT NULL,
    metrics       JSONB NOT NULL,
    artifact_path TEXT  NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS predictions_session_model_uq ON predictions (session_id, model_version);
