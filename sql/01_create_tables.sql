
-- 1. Raw trades: crash-safe deduplication
CREATE TABLE IF NOT EXISTS raw_trades_staging (
    exchange       VARCHAR(20) NOT NULL,
    symbol         VARCHAR(20) NOT NULL,
    trade_id       VARCHAR(100) NOT NULL,
    price          NUMERIC(18,8) NOT NULL,
    quantity       NUMERIC(18,8) NOT NULL,
    side           VARCHAR(10) NOT NULL CHECK (side IN ('buy', 'sell')),
    event_ts       TIMESTAMPTZ NOT NULL,
    ingested_ts    TIMESTAMPTZ NOT NULL,

    PRIMARY KEY (exchange, symbol, trade_id)
);


-- 2. One-minute OHLCV summaries
CREATE TABLE IF NOT EXISTS fact_ohlcv_1m (
    exchange       VARCHAR(20) NOT NULL,
    symbol         VARCHAR(20) NOT NULL,
    bucket_ts      TIMESTAMPTZ NOT NULL,
    open_price     NUMERIC(18,8) NOT NULL,
    high_price     NUMERIC(18,8) NOT NULL,
    low_price      NUMERIC(18,8) NOT NULL,
    close_price    NUMERIC(18,8) NOT NULL,
    volume         NUMERIC(18,8) NOT NULL,
    vwap           NUMERIC(18,8) NOT NULL,
    trade_count    BIGINT NOT NULL,
    is_backfilled  BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (exchange, symbol, bucket_ts)
);


-- 3. Cross-exchange price spreads
CREATE TABLE IF NOT EXISTS fact_cross_exchange_spreads_1m (
    symbol          VARCHAR(20) NOT NULL,
    bucket_ts       TIMESTAMPTZ NOT NULL,
    coinbase_vwap   NUMERIC(18,8) NOT NULL,
    kraken_vwap     NUMERIC(18,8) NOT NULL,
    spread_bps      NUMERIC(18,8) NOT NULL,
    status          VARCHAR(30) NOT NULL,

    PRIMARY KEY (symbol, bucket_ts)
);


-- 4. Ingestion gap tracking and recovery
CREATE TABLE IF NOT EXISTS ingestion_gaps (
    gap_id             BIGSERIAL PRIMARY KEY,
    exchange           VARCHAR(20) NOT NULL,
    symbol             VARCHAR(20) NOT NULL,
    gap_type           VARCHAR(30) NOT NULL
        CHECK (gap_type IN ('HEARTBEAT_TIMEOUT', 'RECON_MISSING_BAR')),
    gap_start_ts       TIMESTAMPTZ NOT NULL,
    gap_end_ts         TIMESTAMPTZ,
    status             VARCHAR(30) NOT NULL
        CHECK (status IN (
            'OPEN',
            'RESOLVED',
            'NO_TRADES_IN_WINDOW',
            'OUT_OF_RETENTION'
        )),
    rows_recovered     BIGINT NOT NULL DEFAULT 0,
    recovery_time_sec  NUMERIC(18,8)
);


-- 5. ETL operational metrics
CREATE TABLE IF NOT EXISTS etl_operational_metrics (
    metric_id             BIGSERIAL PRIMARY KEY,
    run_ts                TIMESTAMPTZ NOT NULL,
    consumer_group        VARCHAR(100) NOT NULL,
    events_processed      BIGINT NOT NULL DEFAULT 0,
    events_per_sec        NUMERIC(18,8),
    duplicates_dropped    BIGINT NOT NULL DEFAULT 0,
    dlq_count             BIGINT NOT NULL DEFAULT 0,
    p95_ingestion_lag_ms  NUMERIC(18,8),
    avg_lag_ms            NUMERIC(18,8),
    late_event            BIGINT NOT NULL DEFAULT 0,
    alert_last_sent_at    TIMESTAMPTZ
);
