-- Migration 003: Add tables for Anomaly Detector
--
-- anomaly_candidates: audit trail for every window the rule filter flagged,
-- whether Haiku was called, and which alert_history row it produced.
--
-- llm_usage: cost tracking — one row per (date, hour), upserted after every call.

CREATE TABLE IF NOT EXISTS anomaly_candidates (
    id               BIGSERIAL    PRIMARY KEY,
    service          TEXT         NOT NULL,
    window_start     TIMESTAMPTZ  NOT NULL,
    window_end       TIMESTAMPTZ  NOT NULL,
    total_requests   INT          NOT NULL,
    error_count      INT          NOT NULL,
    error_rate       DOUBLE PRECISION NOT NULL,
    p99_latency_ms   DOUBLE PRECISION NOT NULL,
    rule_triggered   TEXT         NOT NULL,  -- 'error_rate' | 'p99_latency' | 'error_rate+p99_latency'
    llm_analyzed     BOOLEAN      NOT NULL DEFAULT false,
    alert_history_id BIGINT       REFERENCES alert_history(id),
    detected_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_anomaly_service_detected
    ON anomaly_candidates (service, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_anomaly_unanalyzed
    ON anomaly_candidates (detected_at)
    WHERE llm_analyzed = false;

CREATE TABLE IF NOT EXISTS llm_usage (
    id             BIGSERIAL PRIMARY KEY,
    date           DATE      NOT NULL,
    hour           SMALLINT  NOT NULL CHECK (hour >= 0 AND hour <= 23),
    calls          INT       NOT NULL DEFAULT 0,
    input_tokens   INT       NOT NULL DEFAULT 0,
    output_tokens  INT       NOT NULL DEFAULT 0,
    estimated_usd  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    CONSTRAINT uq_llm_usage_date_hour UNIQUE (date, hour)
);