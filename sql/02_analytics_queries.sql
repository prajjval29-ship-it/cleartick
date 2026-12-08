-- Query 1: 15-minute rolling volatility per coin and exchange
-- Uses the previous close to calculate 1-minute percentage returns,
-- then calculates sample standard deviation over the current + 14 rows.

WITH returns AS (
    SELECT
        symbol,
        exchange,
        bucket_ts,
        close_price,
        (
            close_price - LAG(close_price) OVER (
                PARTITION BY symbol, exchange
                ORDER BY bucket_ts
            )
        ) / NULLIF(
            LAG(close_price) OVER (
                PARTITION BY symbol, exchange
                ORDER BY bucket_ts
            ),
            0
        ) AS pct_return
    FROM fact_ohlcv_1m
)
SELECT
    symbol,
    exchange,
    bucket_ts,
    ROUND(
        STDDEV_SAMP(pct_return) OVER (
            PARTITION BY symbol, exchange
            ORDER BY bucket_ts
            ROWS BETWEEN 14 PRECEDING AND CURRENT ROW
        )::numeric,
        6
    ) AS rolling_15m_volatility
FROM returns
ORDER BY symbol, exchange, bucket_ts;
-- Query 2: Hourly average and peak absolute cross-exchange spread
SELECT
    symbol,
    DATE_TRUNC('hour', bucket_ts) AS hour_bucket,
    COUNT(*) AS sample_minutes,
    ROUND(AVG(ABS(spread_bps))::numeric, 2) AS avg_spread_bps,
    ROUND(MAX(ABS(spread_bps))::numeric, 2) AS peak_spread_bps
FROM fact_cross_exchange_spreads_1m
GROUP BY symbol, DATE_TRUNC('hour', bucket_ts)
ORDER BY hour_bucket DESC, symbol;
-- Query 3: Compare one-minute price movements across exchanges
-- Positive movement means the close increased; negative means it decreased.
-- This compares direction, not millisecond-level exchange leadership.

WITH exchange_moves AS (
    SELECT
        symbol,
        exchange,
        bucket_ts,
        close_price,
        close_price - LAG(close_price) OVER (
            PARTITION BY symbol, exchange
            ORDER BY bucket_ts
        ) AS price_change
    FROM fact_ohlcv_1m
),
paired_moves AS (
    SELECT
        c.symbol,
        c.bucket_ts,
        c.price_change AS coinbase_change,
        k.price_change AS kraken_change
    FROM exchange_moves c
    JOIN exchange_moves k
      ON c.symbol = k.symbol
     AND c.bucket_ts = k.bucket_ts
    WHERE c.exchange = 'coinbase'
      AND k.exchange = 'kraken'
)
SELECT
    symbol,
    bucket_ts,
    coinbase_change,
    kraken_change,
    CASE
    WHEN coinbase_change IS NULL OR kraken_change IS NULL
        THEN 'INSUFFICIENT_PRIOR_DATA'
    WHEN coinbase_change = 0 AND kraken_change = 0
        THEN 'BOTH_UNCHANGED'
    WHEN coinbase_change = 0 OR kraken_change = 0
        THEN 'ONE_UNCHANGED'
    WHEN coinbase_change > 0 AND kraken_change > 0
        THEN 'BOTH_UP'
    WHEN coinbase_change < 0 AND kraken_change < 0
        THEN 'BOTH_DOWN'
    WHEN coinbase_change > 0 AND kraken_change < 0
        THEN 'COINBASE_UP_KRAKEN_DOWN'
    ELSE 'KRAKEN_UP_COINBASE_DOWN'
END AS movement_comparison
FROM paired_moves
ORDER BY bucket_ts DESC, symbol;
-- Query 4: Backfill percentage and ingestion gap/recovery statistics

SELECT
    symbol,
    exchange,
    COUNT(*) AS total_candles,
    COUNT(*) FILTER (WHERE is_backfilled = TRUE) AS backfilled_candles,
    ROUND(
        100.0 * COUNT(*) FILTER (WHERE is_backfilled = TRUE)
        / NULLIF(COUNT(*), 0),
        2
    ) AS backfill_percentage
FROM fact_ohlcv_1m
GROUP BY symbol, exchange
ORDER BY symbol, exchange;


-- Gap ticket and recovery summary
SELECT
    exchange,
    symbol,
    gap_type,
    status,
    COUNT(*) AS gap_count,
    COALESCE(SUM(rows_recovered), 0) AS total_rows_recovered,
    ROUND(AVG(recovery_time_sec)::numeric, 2) AS avg_recovery_time_sec
FROM ingestion_gaps
GROUP BY exchange, symbol, gap_type, status
ORDER BY exchange, symbol, gap_type, status;
-- Query 5: Ingestion throughput, event lag, and operational metrics

-- Event-to-ingestion lag from raw staging data.
-- This is not Kafka consumer lag.
SELECT
    exchange,
    symbol,
    COUNT(*) AS events_in_staging,
    ROUND(
        AVG(EXTRACT(EPOCH FROM (ingested_ts - event_ts)) * 1000)::numeric,
        2
    ) AS avg_event_ingestion_lag_ms,
    ROUND(
        PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (ingested_ts - event_ts)) * 1000
        )::numeric,
        2
    ) AS p95_event_ingestion_lag_ms
FROM raw_trades_staging
GROUP BY exchange, symbol
ORDER BY exchange, symbol;


-- Persisted ETL operational metrics, if available.
SELECT
    DATE_TRUNC('hour', run_ts) AS hour_bucket,
    consumer_group,
    SUM(events_processed) AS total_events_processed,
    ROUND(AVG(events_per_sec)::numeric, 2) AS avg_events_per_sec,
    SUM(duplicates_dropped) AS duplicates_dropped,
    SUM(dlq_count) AS total_dlq_count,
    ROUND(AVG(p95_ingestion_lag_ms)::numeric, 2) AS avg_recorded_p95_lag_ms
FROM etl_operational_metrics
GROUP BY DATE_TRUNC('hour', run_ts), consumer_group
ORDER BY hour_bucket DESC, consumer_group;