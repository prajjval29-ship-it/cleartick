-- Idempotent migration for existing PostgreSQL volumes
ALTER TABLE etl_operational_metrics
    ADD COLUMN IF NOT EXISTS avg_lag_ms NUMERIC(18,8),
    ADD COLUMN IF NOT EXISTS late_event BIGINT NOT NULL DEFAULT 0;
