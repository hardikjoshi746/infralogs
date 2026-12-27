CREATE TABLE IF NOT EXISTS logs (
    id                BIGSERIAL PRIMARY KEY,
    redis_message_id  TEXT        NOT NULL,
    service           TEXT        NOT NULL,
    event             TEXT        NOT NULL,
    level             TEXT        NOT NULL,
    log_timestamp     TIMESTAMPTZ NOT NULL,
    trace_id          TEXT,
    schema_version    SMALLINT    NOT NULL DEFAULT 1,
    payload           JSONB       NOT NULL DEFAULT '{}',
    retention_tier    TEXT        NOT NULL DEFAULT 'hot'
                          CHECK (retention_tier IN ('hot', 'warm', 'cold')),
    inserted_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_logs_redis_message_id UNIQUE (redis_message_id)
);
CREATE INDEX IF NOT EXISTS idx_logs_service_level ON logs (service, level);
CREATE INDEX IF NOT EXISTS idx_logs_trace_id ON logs (trace_id) WHERE trace_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_logs_log_timestamp ON logs (log_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_logs_retention_tier ON logs (retention_tier);

CREATE TABLE IF NOT EXISTS alert_history (
    id              BIGSERIAL PRIMARY KEY,
    alert_key       TEXT        NOT NULL,
    service         TEXT        NOT NULL,
    level           TEXT        NOT NULL,
    first_seen_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    occurrence_count INT        NOT NULL DEFAULT 1,
    status          TEXT        NOT NULL DEFAULT 'open'
                        CHECK (status IN ('open', 'acknowledged', 'resolved')),
    llm_explanation JSONB,
    notified_at     TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_alert_key UNIQUE (alert_key)
);
CREATE INDEX IF NOT EXISTS idx_alert_history_service ON alert_history (service, status);
CREATE INDEX IF NOT EXISTS idx_alert_history_last_seen ON alert_history (last_seen_at DESC);
