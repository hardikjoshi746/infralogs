-- Migration 002: promote latency_ms and status to top-level columns
-- These were previously buried in the payload JSONB. The Anomaly Detector
-- rule engine needs avg(latency_ms) and COUNT(*) WHERE status='error' as
-- plain SQL — not JSONB extraction — so they must be first-class columns.

ALTER TABLE logs ADD COLUMN IF NOT EXISTS latency_ms  DOUBLE PRECISION;
ALTER TABLE logs ADD COLUMN IF NOT EXISTS status       TEXT;

-- Partial index used by the rule-based filter: "error rate per service in window"
CREATE INDEX IF NOT EXISTS idx_logs_service_error
    ON logs (service, log_timestamp DESC)
    WHERE level = 'error';

-- Index for latency p99 queries: "p99 latency per service in last N minutes"
CREATE INDEX IF NOT EXISTS idx_logs_service_latency
    ON logs (service, log_timestamp DESC)
    WHERE latency_ms IS NOT NULL;