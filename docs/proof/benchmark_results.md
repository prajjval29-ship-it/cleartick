# ClearTick Benchmark & Replay Verification Results

This report records the verified measurements from ClearTick's 30-minute sustained ingestion run and subsequent Kafka offset replay test. Only values directly observed in PostgreSQL, Kafka consumer-group checks, and saved repository evidence files are reported.

---

## 1. Evidence Sources Used

- Sustained run window log: [sustained_run.txt](../../sustained_run.txt)
- Replay consumer log: [replay_evidence.txt](../../replay_evidence.txt)
- Analytical SQL definitions: [02_analytics_queries.sql](../../sql/02_analytics_queries.sql)

---

## 2. 30-Minute Sustained Run

### Test Window & Scope
- **Start UTC:** `2026-12-08T15:27:23.5273879Z`
- **End UTC:** `2026-12-08T15:57:44.0104397Z`
- **Duration:** `1820.483` seconds (`30.34` minutes)
- **Streams active:** Coinbase and Kraken live WebSockets for `BTC-USD`, `ETH-USD`, `SOL-USD` -> Kafka `trades.raw` -> PostgreSQL `etl_postgres.py` (`cg_postgres_etl`).

### Measured Metrics & Formulas

| Metric | Formula / Source | Measured Value | Scope & Measurement Note |
| --- | --- | --- | --- |
| **Persisted Trades (Run Window)** | `COUNT(*)` in `raw_trades_staging` where `ingested_ts` in `[Start UTC, End UTC]` | **`124,651`** | Deduplicated trade events persisted to PostgreSQL during the run window |
| **Average Throughput** | `124,651 / 1820.483` | **`68.47 trades/sec`** | Measured from persisted `raw_trades_staging` trades over exact run duration (`1820.483` s) |
| **p95 Event-to-Ingestion Delay** | `PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (ingested_ts - event_ts)) * 1000)` | **`1605.44 ms`** | Measured across the `124,651` persisted trades in the run window |

### Explicit Metric Boundaries
- **Event-to-ingestion delay vs. Kafka consumer lag:** `1605.44 ms` measures **event-to-ingestion delay (`ingested_ts - event_ts`)** — the difference between the exchange trade timestamp (`event_ts`) and producer `TradeEvent` ingestion timestamp (`ingested_ts`) — **not** historical Kafka consumer lag.
- **Historical Kafka consumer lag:** Per-message DB commit timestamps and historical Kafka consumer-group lag during the sustained run were **not recorded** (`etl_operational_metrics` contains no sustained-run rows, and no `etl_postgres.py` stdout log was saved for the sustained run itself). No p95 Kafka consumer lag value is claimed.

---

## 3. Duplicate Replay Verification

### Replay Procedure
1. Baseline 1-minute candle totals were queried in `fact_ohlcv_1m` for the sustained-run bucket window (`2026-12-08T15:27:00Z` through `2026-12-08T15:57:00Z`).
2. With `cg_postgres_etl` stopped, Kafka consumer group offsets on topic `trades.raw` were reset to `2026-12-08T15:52:00Z`, queuing approximately `21,600` previously processed messages for replay.
3. `src/cleartick/consumers/etl_postgres.py` was started and allowed to drain all replayed messages while capturing stdout to [replay_evidence.txt](../../replay_evidence.txt).
4. `fact_ohlcv_1m` totals and Kafka consumer-group lag were re-checked after replay completed.

### Verified Replay Measurements

| Check | Before Replay | After Replay | Observed Outcome |
| --- | --- | --- | --- |
| **`fact_ohlcv_1m` Candles (`15:27`–`15:57 UTC`)** | `186` | `186` | Unchanged |
| **`fact_ohlcv_1m` Total Volume** | `76289.93953013` | `76289.93953013` | Unchanged |
| **`fact_ohlcv_1m` Total Trade Count** | `127762` | `127762` | Unchanged |
| **Final Kafka Consumer Lag (`cg_postgres_etl`)** | `0` | `0` across all partitions | Fully caught up |

- **Captured ETL replay metrics ([replay_evidence.txt](../../replay_evidence.txt)):**
  - `ETL Metrics | events_per_sec=134.86 | avg_lag_ms=1239.33 | duplicates_dropped=8092` (line 8753)
  - `ETL Metrics | events_per_sec=144.98 | avg_lag_ms=1250.70 | duplicates_dropped=8699` (line 17461)
  - `ETL Metrics | events_per_sec=79.25 | avg_lag_ms=1319.89 | duplicates_dropped=4809` (line 22281)
  - Total across the three active 60-second intervals: `8092 + 8699 + 4809 = 21,600` dropped duplicates (`21,600` `Duplicate skipped:` lines and `0` `Inserted trade:` lines).

### Scope of Guarantee
- This test verifies **idempotent handling** in `etl_postgres.py` for replayed `trades.raw` events while the original trade IDs are still present in `raw_trades_staging` (`PRIMARY KEY (exchange, symbol, trade_id)` with `ON CONFLICT DO NOTHING`, skipping `recompute_ohlcv_candle()` when `inserted == 0`).
- It does **not** prove general exactly-once processing across the entire pipeline (for example, `raw_trades_staging` deletes rows older than `24` hours via `cleanup_old_staging()`, and `s3_archiver.py` provides at-least-once S3 Parquet uploads).
