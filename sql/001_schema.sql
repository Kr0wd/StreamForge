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
