# ClearTick Failure Scenarios & Verified Behavior

This document describes only the failure and recovery behaviors implemented and verifiable in the current ClearTick codebase. Each scenario distinguishes automatic handling from manual steps and states known code limitations.

---

## Summary Matrix

| Scenario | Detection / Trigger | Automatic Behavior | State / Data Preserved or Updated | Manual Step / Limitation |
| --- | --- | --- | --- | --- |
| **WebSocket disconnect or producer crash** | Exception or stream end in `coinbase_client.py` / `kraken_client.py` | Stops producer cleanly (`producer.stop()` in `live_ingestion.py`); ETL flags `FEED TIMEOUT` after `> 60s` | In-flight trades already acknowledged by Kafka (`acks="all"`) remain in `trades.raw` | **No automatic WS reconnect.** Must restart `live_ingestion.py` manually; outage ticket is written only after heartbeats/trades resume |
| **Quiet market (no incoming trades)** | `now_utc - last_trade_wall_time >= 15s` while `feed.heartbeat` arrives within `60s` | `etl_postgres.py` keeps `heartbeat_status = True` and runs `find_newly_eligible_buckets()` (`watermark = now_utc - 10s`) | Existing `fact_ohlcv_1m` buckets finalize cleanly; no false `HEARTBEAT_TIMEOUT` ticket | Quiet minutes with zero trades have no `fact_ohlcv_1m` row; Signal B flags them `OPEN` until `gap_healer.py` marks `NO_TRADES_IN_WINDOW` |
| **ETL consumer interruption & restart** | Process exit / `KeyboardInterrupt` / loop `break` in `etl_postgres.py` | `enable.auto.commit = False`; Kafka offset is committed only after `conn.commit()` | Committed trades/candles stay in `raw_trades_staging` & `fact_ohlcv_1m`; uncommitted messages remain unacknowledged in Kafka | **No auto-restart.** Must restart `etl_postgres.py` manually; in-memory `outage_start_ts` / `finalized_buckets` reset on restart |
| **Kafka message replay / duplicate events** | Crash between `conn.commit()` and `consumer.commit()`, or manual offset rewind | `raw_trades_staging` `ON CONFLICT (exchange, symbol, trade_id) DO NOTHING`; `recompute_ohlcv_candle()` runs only if `inserted == 1` | `fact_ohlcv_1m` volume and `trade_count` remain unchanged; `duplicates_dropped` increments | Protected only while trades remain in `raw_trades_staging` (`cleanup_old_staging()` deletes rows `> 24h` old); `s3_archiver.py` can re-upload duplicate Parquet batches on crash before offset commit |
| **PostgreSQL transaction failure / rollback** | Exception in `etl_postgres.py`, `gap_healer.py`, or `spread_alerter.py` | Calls `conn.rollback()` before exiting or continuing | No partial staging rows, candles, gap resolutions, or cooldown timestamps are committed | `etl_postgres.py` exits on DB error (`break` / `raise`) and needs manual restart; `gap_healer.py` leaves failed ticket `OPEN` for next manual run |
| **Missing 1-minute candle detection & recovery** | Signal A (`> 60s` silence + recovery) or Signal B (`audit_missing_candles()` every `900s` over last `60` closed min) | Inserts non-overlapping `OPEN` rows in `ingestion_gaps`; `gap_healer.py` upserts REST bars (`is_backfilled = TRUE`) and resolves ticket in one txn | `fact_ohlcv_1m` gets missing 1m bars; `ingestion_gaps` records `RESOLVED` / `NO_TRADES_IN_WINDOW`, `rows_recovered`, `recovery_time_sec` | `gap_healer.py` must be run manually (or via external scheduler); Signal B only audits the last `60` closed minutes and skips streams with zero prior bars |
| **REST recovery limits / out-of-retention / HTTP errors** | Coinbase `300`-bar cap, Kraken `720`-minute (`12h`) window, or `httpx` HTTP error | Coinbase chunks `<= 300` bars (`1.0s` pacing); Kraken gaps `> 720m` mark `OUT_OF_RETENTION`; HTTP errors roll back and leave ticket `OPEN` | In-retention bars (if partial) are saved; unrecoverable Kraken history is marked `OUT_OF_RETENTION`; failed tickets remain `OPEN` | **No in-process HTTP retry/backoff** in `gap_healer.py`; Kraken bars older than `720m` cannot be recovered; Coinbase REST `vwap` is approximated and `trade_count = 0` |
| **SNS notification failure** | Exception raised by `sns_client.publish()` in `spread_alerter.py` | `send_alert_if_allowed()` catches exception, runs `conn.rollback()`, logs error, returns `"ERROR"` | `alert_last_sent_at` is **not** written to `etl_operational_metrics`, so cooldown is not triggered | **No automatic retry.** `spread_alerter.py` is single-pass; retry happens on the next manual/scheduled run |

---

## Detailed Failure Scenarios

### 1. Coinbase or Kraken WebSocket Disconnect / No Incoming Trades

- **What fails or gets interrupted:**
  - Either `coinbase_main()` (`src/cleartick/producer/coinbase_client.py`) or `kraken_main()` (`src/cleartick/producer/kraken_client.py`) loses its WebSocket connection, or a market pair experiences a quiet period with no trades.
- **How ClearTick detects or handles it:**
  - **Real disconnect:** Neither client implements an automatic reconnect loop or backoff. When `await websocket.recv()` raises an exception or exits, `asyncio.gather()` in `src/cleartick/producer/live_ingestion.py` exits and stops `kafkaTradeProducer`. On the consumer side, `etl_postgres.py` checks `last_healthy_ts[exchange]` on every `consumer.poll(timeout=1.0)` and sets `heartbeat_status[exchange] = False` plus `outage_start_ts[exchange] = last_seen` once `(now_utc - last_healthy_ts[exchange]) > 60` seconds.
  - **Quiet market (no trades, heartbeats still arriving):** Both clients forward exchange heartbeats to Kafka topic `feed.heartbeat`. Each heartbeat refreshes `last_healthy_ts[exchange]`, keeping `heartbeat_status[exchange] = True`. When `msg is None` and `15` seconds have passed since `last_trade_wall_time[stream_key]`, `etl_postgres.py` runs `find_newly_eligible_buckets()` using `watermark = now_utc - 10s` to finalize existing buckets without opening a `HEARTBEAT_TIMEOUT` ticket.
- **State / data preserved or updated:**
  - Trades already sent with `AIOKafkaProducer(acks="all", enable_idempotence=True)` remain durable in Kafka `trades.raw`.
  - Once heartbeats or trades resume (after producer restart), `etl_postgres.py` inserts `OPEN` `HEARTBEAT_TIMEOUT` tickets in `ingestion_gaps` for all symbols in `EXCHANGE_SYMBOLS[exchange]` covering `[outage_start_ts, received_at]`.
- **Limitations & manual recovery:**
  - **No automatic WebSocket reconnect:** You must manually restart `python -m src.cleartick.producer.live_ingestion`.
  - **In-memory outage state:** `last_healthy_ts` and `outage_start_ts` live only in `etl_postgres.py` memory; if `etl_postgres.py` restarts before the feed recovers, Signal A does not record that outage (Signal B's 15-minute audit acts as fallback within its 60-minute window).
  - **Validation errors exit the producer:** Normalization/Pydantic failures in `coinbase_client.py` or `kraken_client.py` are not routed to a Kafka DLQ topic in the current producer code; an invalid payload raises an exception and exits the producer.

---

### 2. ETL Consumer Process Interruption and Restart

- **What fails or gets interrupted:**
  - `src/cleartick/consumers/etl_postgres.py` (`cg_postgres_etl`) is terminated (`KeyboardInterrupt`, crash, or unhandled error) while reading `trades.raw` and `feed.heartbeat`.
- **How ClearTick detects or handles it:**
  - The Kafka consumer is configured with `"enable.auto.commit": False` and `"auto.offset.reset": "earliest"`.
  - Offsets are committed synchronously (`consumer.commit(message=msg, asynchronous=False)`) only **after** `conn.commit()` succeeds in PostgreSQL.
  - On restart, Kafka resumes delivery from the last committed offset.
- **State / data preserved or updated:**
  - All trades/candles committed to PostgreSQL before the interruption are preserved in `raw_trades_staging` and `fact_ohlcv_1m`.
  - Any message processed or partially processed without a Kafka offset commit is re-delivered by Kafka upon restart.
- **Limitations & manual recovery:**
  - **Manual restart required:** `etl_postgres.py` does not supervise or restart itself.
  - **Volatile in-memory state:** `max_event_ts_by_stream`, `last_trade_wall_time`, `finalized_buckets`, `last_healthy_ts`, `outage_start_ts`, and `last_audit` / `last_cleanup` timers reset when the process restarts.
  - **No zero-data-loss guarantee during extended consumer+producer downtime:** If Kafka retention expires or both producer and consumer are down beyond Signal B's 60-minute lookback, recovery relies on manual intervention or `gap_healer.py` within exchange REST retention.

---

### 3. Kafka Message Replay or Duplicate Events

- **What fails or gets interrupted:**
  - `etl_postgres.py` crashes after `conn.commit()` but before `consumer.commit()`, an exchange/producer delivers a duplicate trade, or Kafka consumer offsets are manually rewound to replay past trades.
- **How ClearTick detects or handles it:**
  - `raw_trades_staging` enforces `PRIMARY KEY (exchange, symbol, trade_id)`.
  - Every trade insert uses `INSERT INTO raw_trades_staging (...) VALUES (...) ON CONFLICT (exchange, symbol, trade_id) DO NOTHING`.
  - `recompute_ohlcv_candle()` executes **only when `cur.rowcount == 1`** (`inserted == 1`). When `inserted == 0`, candle recomputation is skipped and `duplicates_dropped` increments.
- **State / data preserved or updated:**
  - `raw_trades_staging` rejects duplicate `(exchange, symbol, trade_id)` rows.
  - `fact_ohlcv_1m` prices, `volume`, `vwap`, and `trade_count` remain unchanged on replayed trades.
- **Limitations & manual recovery:**
  - **24-hour staging retention boundary:** `cleanup_old_staging(conn)` runs every `3600` seconds and deletes rows from `raw_trades_staging` where `ingested_ts < NOW() - INTERVAL '24 hours'`. Replaying trades older than 24 hours after cleanup is no longer blocked by `raw_trades_staging`.
  - **Cold-storage Parquet archiver (`src/cleartick/consumers/s3_archiver.py`):** `cg_s3_parquet_lake` commits Kafka offsets only after S3 `put_object()` returns HTTP 200. If `s3_archiver.py` crashes after uploading to S3 but before `consumer.commit()`, restarting it replays those messages and writes another `part-<ns>.parquet` file (at-least-once S3 delivery, not exactly-once).

---

### 4. PostgreSQL Transaction Failure or Rollback

- **What fails or gets interrupted:**
  - A database constraint error, connection drop, or exception occurs during a PostgreSQL write in `etl_postgres.py`, `gap_healer.py`, or `spread_alerter.py`.
- **How ClearTick detects or handles it:**
  - **`etl_postgres.py`:** Both trade processing (`insert_heartbeat_gap_tickets` + `raw_trades_staging` insert + `recompute_ohlcv_candle`) and heartbeat recovery (`insert_heartbeat_gap_tickets`) run inside explicit transactions. On exception, `conn.rollback()` executes, `consumer.commit()` is skipped, and the consumer loop executes `break` and exits. `cleanup_old_staging()` and `audit_missing_candles()` also execute `conn.rollback()` and re-raise on failure.
  - **`gap_healer.py`:** `heal_single_gap()` upserts recovered candles into `fact_ohlcv_1m` and updates `ingestion_gaps` in one transaction (`conn.commit()`). On exception, `heal_open_gaps()` runs `conn.rollback()`, prints the error, and leaves the ticket `status = 'OPEN'`.
  - **`spread_alerter.py`:** `compute_and_upsert_spreads()` rolls back and re-raises on error; `send_alert_if_allowed()` rolls back on error so partial cooldown state is not committed.
- **State / data preserved or updated:**
  - No partial or half-committed rows are persisted; rolled-back transactions leave target tables unchanged.
- **Limitations & manual recovery:**
  - In `etl_postgres.py`, a transaction failure exits the consumer (`break` / `raise`), requiring manual inspection (e.g., verifying Postgres container health) and manual consumer restart.

---

### 5. Missing 1-Minute Candle Detection and Recovery

- **What fails or gets interrupted:**
  - One or more 1-minute buckets in `fact_ohlcv_1m` are missed due to a feed outage, producer crash, or combined producer/consumer downtime.
- **How ClearTick detects or handles it:**
  - **Signal A (`HEARTBEAT_TIMEOUT`):** Triggered in `etl_postgres.py` after `> 60s` without trades or heartbeats, inserting `OPEN` tickets upon feed recovery.
  - **Signal B (`RECON_MISSING_BAR`):** `audit_missing_candles()` runs every `900` seconds (`15` minutes), generating expected 1-minute UTC buckets over the trailing `60` closed minutes (`latest_closed_bucket - 59 min` through `latest_closed_bucket`, bounded by `MIN(bucket_ts)` per `(exchange, symbol)` in `fact_ohlcv_1m`). It excludes buckets already present in `fact_ohlcv_1m` or covered by `ingestion_gaps` rows with `status IN ('OPEN', 'NO_TRADES_IN_WINDOW', 'OUT_OF_RETENTION')`, merges contiguous missing minutes into `[gap_start_ts, gap_end_ts)`, and inserts `OPEN` `RECON_MISSING_BAR` tickets.
  - **Recovery (`src/cleartick/reconciler/gap_healer.py`):** Queries `ingestion_gaps WHERE status = 'OPEN'`, fetches 1-minute REST candles from Coinbase or Kraken, upserts into `fact_ohlcv_1m` (`is_backfilled = TRUE`, `ON CONFLICT (exchange, symbol, bucket_ts) DO UPDATE`), and updates the ticket to `RESOLVED` (with `rows_recovered` and `recovery_time_sec`) or `NO_TRADES_IN_WINDOW` in one transaction.
- **State / data preserved or updated:**
  - Missing 1-minute candles are populated in `fact_ohlcv_1m` with `is_backfilled = TRUE`. Partial live candles overlapping a gap are updated idempotently without duplicate rows.
- **Limitations & manual recovery:**
  - `gap_healer.py` is a single-pass script (`python -m src.cleartick.reconciler.gap_healer`) and must be run manually or scheduled externally.
  - Signal B only audits the trailing `60` closed minutes and skips any `(exchange, symbol)` stream that has zero rows in `fact_ohlcv_1m`.
  - Backfill recovers 1-minute `fact_ohlcv_1m` bars only — missed raw ticks are not backfilled into `raw_trades_staging`, Kafka, or S3 Parquet.

---

### 6. REST Recovery Limits, Retention Boundaries & HTTP Errors

- **What fails or gets interrupted:**
  - A gap spans more than `300` minutes on Coinbase, exceeds Kraken's `720`-minute (`12`-hour) retention window, falls on a zero-trade minute, or encounters a transient HTTP error (e.g., HTTP 429 or 503).
- **How ClearTick detects or handles it:**
  - **Coinbase chunking:** `fetch_coinbase_candles()` splits gaps into sequential chunks of at most `300` 1-minute buckets (`COINBASE_MAX_CANDLES_PER_REQ = 300`).
  - **Kraken 720-minute retention boundary:** Before calling Kraken, `heal_single_gap()` compares the target window against `retention_cutoff = floor_minute(eval_now) - 720 minutes`:
    - If `target_end_exclusive <= retention_cutoff`, no HTTP call is made and the ticket is marked `OUT_OF_RETENTION` (`rows_recovered = 0`).
    - If `start_bucket < retention_cutoff < target_end_exclusive`, it fetches only `[retention_cutoff, target_end_exclusive)`, upserts those bars, and marks the ticket `OUT_OF_RETENTION`.
  - **Quiet windows:** Zero positive-volume candles returned inside retention sets status `NO_TRADES_IN_WINDOW`.
  - **Rate-limit pacing & HTTP errors:** `RequestPacer` sleeps `1.0` second (`HTTP_PACE_SECONDS = 1.0`) between REST calls (`timeout = 15.0s`). On any HTTP/API error (`response.raise_for_status()` or Kraken `error` field), `heal_open_gaps()` rolls back, prints the error, leaves the ticket `OPEN`, and continues to remaining tickets.
- **State / data preserved or updated:**
  - Existing `fact_ohlcv_1m` data is untouched on HTTP errors; tickets remain `OPEN` until a subsequent run succeeds or are closed honestly as `OUT_OF_RETENTION` / `NO_TRADES_IN_WINDOW`.
- **Limitations & manual recovery:**
  - **No automatic HTTP retry or backoff:** Transient HTTP 429/503 failures require re-running `python -m src.cleartick.reconciler.gap_healer`.
  - **Unrecoverable Kraken history:** Kraken bars older than 12 hours cannot be recovered from `/0/public/OHLC`.
  - **Coinbase REST approximations:** Backfilled Coinbase candles approximate `vwap` as `(high + low + close) / 3` and set `trade_count = 0`.

---

### 7. AWS SNS Notification Failures

- **What fails or gets interrupted:**
  - `sns_client.publish()` in `src/cleartick/reconciler/spread_alerter.py` fails (e.g., AWS credentials error, network failure, invalid `SNS_TOPIC_ARN`, or SNS throttling) when one of the three alert rules fires (`SPREAD_DIVERGENCE`, `FEED_SILENCE`, or `DLQ_THRESHOLD`).
- **How ClearTick detects or handles it:**
  - `send_alert_if_allowed()` checks the `15`-minute per-alert-type cooldown (`alert:<ALERT_TYPE>` in `etl_operational_metrics`), commits the read transaction, then calls `sns_client.publish(...)`.
  - `record_alert_sent()` is executed **only after** `sns_client.publish(...)` returns without raising.
  - On any exception, `send_alert_if_allowed()` calls `conn.rollback()`, prints `Failed to send SNS alert (<alert_type>): <exc>`, and returns `"ERROR"`.
- **State / data preserved or updated:**
  - Computed spreads already saved by `compute_and_upsert_spreads()` remain in `fact_cross_exchange_spreads_1m`.
  - `alert_last_sent_at` is **not** written to `etl_operational_metrics`, preventing a failed send from activating the 15-minute cooldown and suppressing the alert.
- **Limitations & manual recovery:**
  - **Single-pass execution / no automatic retry:** `spread_alerter.py` does not retry failed SNS calls in a loop; retrying requires running `python -m src.cleartick.reconciler.spread_alerter` again (and verifying AWS credentials, region, and `SNS_TOPIC_ARN` in `.env` if the error was configuration-related).
  - **Missing `SNS_TOPIC_ARN`:** `main()` raises `ValueError` immediately on startup if `SNS_TOPIC_ARN` is missing or left as the placeholder `"your_sns_topic_arn"`.
