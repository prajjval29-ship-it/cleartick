# ClearTick Exchange API Limits, Backfill Constraints & Guarantees

This document describes the exchange REST API limits, ClearTick implementation constraints, rate-limit/retry behavior, and recovery guarantees based directly on the current codebase (`src/cleartick/reconciler/gap_healer.py`, `src/cleartick/consumers/etl_postgres.py`, `src/cleartick/producer/coinbase_client.py`, `src/cleartick/producer/kraken_client.py`, and `sql/01_create_tables.sql`).

---

## 1. Exchange REST API Capabilities & Per-Request Limits

ClearTick's self-healing worker (`src/cleartick/reconciler/gap_healer.py`) recovers **1-minute OHLCV candles** (not raw ticks) from public exchange REST endpoints:

| Exchange | Endpoint Used | Request Parameters | Per-Request / Retention Limit | Response Shape |
| --- | --- | --- | --- | --- |
| **Coinbase Exchange** | `GET https://api.exchange.coinbase.com/products/{product_id}/candles` | `granularity=60`, `start`, `end` (ISO 8601 UTC), `product_id` in `BTC-USD`, `ETH-USD`, `SOL-USD` | **300 candles per request** (`300` 1-minute bars = 5 hours) | Array of `[time, low, high, open, close, volume]` (newest-first, Unix epoch seconds). Omits `vwap`, `trade_count`, and zero-trade minutes. |
| **Kraken** | `GET https://api.kraken.com/0/public/OHLC` | `pair` (`BTC/USD`, `ETH/USD`, `SOL/USD`), `interval=1`, `since` (Unix epoch seconds) | **Up to 720 recent 1-minute OHLC intervals** (~12 hours; the latest interval may still be forming) | JSON `result` containing pair array `[time, open, high, low, close, vwap, volume, count]` and `last`. Includes zero-trade minutes with `count=0`, `volume="0.0"`, `vwap="0.0"`. |

> **Note:** ClearTick uses the Coinbase Exchange REST endpoint (`/products/{product_id}/candles`, 300 candles/request), not the Coinbase Advanced Trade endpoint.

---

## 2. Constraints & Normalization Implemented in ClearTick

- **Coinbase chunk size (`COINBASE_MAX_CANDLES_PER_REQ = 300`)**: `fetch_coinbase_candles()` divides any `[start_bucket, end_exclusive)` target window into sequential chunks of at most 300 1-minute buckets (`chunk_start` through `min(chunk_start + 299 min, end_exclusive - 1 min)`).
- **Kraken retention boundary (`KRAKEN_RETENTION_MINUTES = 720`)**: `heal_single_gap()` calculates `retention_cutoff = floor_minute(eval_now) - 720 minutes` before calling Kraken.
- **Closed-minute boundary (`compute_target_window()`)**:
  - `start_bucket = floor_minute(gap_start_ts)`
  - `target_end_exclusive = min(max(start_bucket + 1 min, ceil_minute(gap_end_ts)), current_minute)` (or `current_minute` when `gap_end_ts` is `NULL`).
  - Tickets whose target window has no closed 1-minute buckets yet (`target_end_exclusive <= start_bucket`) are skipped and remain `OPEN`.
- **Schema `NOT NULL` adaptations (`fact_ohlcv_1m`)**:
  - `sql/01_create_tables.sql` defines `vwap NUMERIC(18,8) NOT NULL` and `trade_count BIGINT NOT NULL`.
  - **Coinbase**: Because Coinbase's candle array does not include `vwap` or `trade_count`, ClearTick approximates `vwap` using the typical price `((high_price + low_price + close_price) / 3)` quantized to 8 decimal places, and sets `trade_count = 0`. Rows with `volume <= 0` are skipped.
  - **Kraken**: Rows with `trade_count <= 0` or `volume <= 0` are skipped so zero-trade bars (`vwap = "0.0"`) are not inserted into `fact_ohlcv_1m`. If a positive-volume Kraken candle has `vwap <= 0`, it falls back to `((high_price + low_price + close_price) / 3)`.
- **Single-transaction atomicity**: For each ticket, `heal_single_gap()` upserts recovered rows into `fact_ohlcv_1m` (`is_backfilled = TRUE`, `ON CONFLICT (exchange, symbol, bucket_ts) DO UPDATE`) and updates `ingestion_gaps` (`status`, `rows_recovered`, `recovery_time_sec`) in the same PostgreSQL transaction before `conn.commit()`.
- **Gap detection scope (`etl_postgres.py`)**:
  - **Signal A (`HEARTBEAT_TIMEOUT`)**: Opens `OPEN` tickets for all symbols of an exchange when neither trades nor heartbeats arrive for `> 60` seconds and activity later resumes.
  - **Signal B (`RECON_MISSING_BAR`)**: Audits every 900 seconds (15 minutes) across the last 60 closed 1-minute buckets (`latest_closed_bucket - 59 minutes` through `latest_closed_bucket`, clamped to `MIN(bucket_ts)` per stream in `fact_ohlcv_1m`), skipping windows already covered by `OPEN`, `NO_TRADES_IN_WINDOW`, or `OUT_OF_RETENTION` tickets.

---

## 3. How These Limits Affect Gap Recovery & Backfill

1. **Multi-hour Coinbase gaps (> 5 hours)**: Automatically require multiple chunked REST requests (`ceil(minutes / 300)` calls per symbol), each spaced by `1.0` second.
2. **Kraken gaps older than 12 hours (`> 720` minutes)**:
   - **Fully out of retention** (`target_end_exclusive <= retention_cutoff`): ClearTick skips the HTTP call entirely, sets `rows_recovered = 0`, and marks the ticket `OUT_OF_RETENTION`.
   - **Partially out of retention** (`start_bucket < retention_cutoff < target_end_exclusive`): ClearTick fetches and upserts only the in-retention portion `[retention_cutoff, target_end_exclusive)` and marks the ticket `OUT_OF_RETENTION` so the recoverable minutes are saved while the unrecoverable older tail does not retry forever.
3. **Quiet market minutes (zero trades)**:
   - When a REST call succeeds inside retention but yields `0` valid positive-volume candles (`rows_recovered == 0`), ClearTick marks the ticket `NO_TRADES_IN_WINDOW` instead of `RESOLVED`, preventing repeated re-audits and infinite retries.
4. **Partial-minute overlaps**:
   - For `HEARTBEAT_TIMEOUT` tickets ending mid-minute, `ceil_minute(gap_end_ts)` includes that partial minute. `ON CONFLICT (exchange, symbol, bucket_ts) DO UPDATE` overwrites any partial live row with the complete REST candle and sets `is_backfilled = TRUE`.

---

## 4. Rate-Limit & Retry Behavior Implemented in Code

- **Proactive request pacing (`RequestPacer`)**: Enforces `HTTP_PACE_SECONDS = 1.0` between consecutive REST requests across all tickets and chunks using `time.monotonic()` and `time.sleep()`.
- **Request timeout**: `httpx.Client(timeout=HTTP_TIMEOUT_SECONDS)` sets a `15.0`-second timeout per HTTP call.
- **No in-process retry loop or backoff**: `gap_healer.py` does **not** automatically retry failed HTTP requests (such as HTTP 429 or 503) or apply exponential backoff within a single run.
- **Failure isolation per ticket**: `heal_open_gaps()` wraps each `heal_single_gap()` call in `try ... except Exception`. On any HTTP error (`response.raise_for_status()`), Kraken API `error` payload, or database error:
  - `conn.rollback()` runs so no partial candles or status updates are persisted.
  - The ticket remains `status = 'OPEN'`.
  - Processing continues to the remaining `OPEN` tickets, and failed tickets are retried on the next invocation of `python -m src.cleartick.reconciler.gap_healer`.

---

## 5. What ClearTick Can Recover vs. What It Cannot Guarantee

### What ClearTick Can Recover
- Missing closed 1-minute OHLCV bars in PostgreSQL `fact_ohlcv_1m` (flagged `is_backfilled = TRUE`) for `OPEN` `HEARTBEAT_TIMEOUT` and `RECON_MISSING_BAR` tickets, provided:
  - Coinbase gaps fall within Coinbase's available Exchange REST candle history.
  - Kraken gaps fall within the most recent 720 minutes (12 hours) at the time `gap_healer.py` runs.

### What ClearTick Cannot Guarantee (No Zero-Data-Loss Guarantee)
- **Complete recovery after extended outages**: Any Kraken downtime older than 720 minutes (12 hours) before `gap_healer.py` runs cannot be backfilled from `/0/public/OHLC` and is permanently recorded as `OUT_OF_RETENTION`.
- **Discovery of old unrecorded gaps**: `audit_missing_candles()` in `etl_postgres.py` only inspects the trailing 60 closed 1-minute buckets per 15-minute cycle. If both producer and consumer are down for longer than 1 hour without an existing `OPEN` ticket, minutes older than the 60-minute audit window will not be flagged by Signal B.
- **Raw tick backfill (`raw_trades_staging` / Kafka / S3 Parquet)**: `gap_healer.py` writes aggregated 1-minute bars directly to `fact_ohlcv_1m`. Missed individual trades during producer outages are **not** replayed into Kafka `trades.raw`, `raw_trades_staging`, or S3 Parquet archives.
- **Exact tick-level parity on backfilled candles**: Coinbase REST backfills use `(high + low + close) / 3` as a `vwap` approximation and `trade_count = 0`, which can differ from live WebSocket tick-computed `vwap` and `trade_count`.
- **Unattended WebSocket reconnection**: In `src/cleartick/producer/coinbase_client.py` and `src/cleartick/producer/kraken_client.py`, neither WebSocket client currently wraps its receive loop in automatic reconnect/backoff logic, so a dropped WebSocket requires process restart or external supervision.
- **Zero data loss**: ClearTick provides idempotent PostgreSQL ingestion (`ON CONFLICT DO NOTHING` in `raw_trades_staging`, `ON CONFLICT DO UPDATE` in `fact_ohlcv_1m`) and bounded REST candle self-healing, not guaranteed zero data loss across arbitrary network, exchange, or host outages.
