# ClearTick

ClearTick is a real-time crypto market data pipeline I built to ingest live trades from **Coinbase** and **Kraken** across **`BTC-USD`**, **`ETH-USD`**, and **`SOL-USD`**. It streams normalized events through **Apache Kafka**, builds deduplicated 1-minute OHLCV/VWAP candles in **PostgreSQL**, archives raw trades to **AWS S3** as Snappy Parquet, patches missing candles through exchange REST APIs, and sends cross-exchange spread and health alerts over **AWS SNS**.

The main goal of the project wasn't just moving ticks from A to B—it was handling the messy failure modes that show up in real streaming systems: exchange WebSocket drops, malformed messages, duplicate replays, late-arriving trades within a minute bucket, REST API retention cliffs, and keeping database transactions aligned with Kafka offset commits.

---

## How the Pipeline Works

```text
Coinbase WS (matches, heartbeat) ──┐
Kraken v2 WS (trade, heartbeat)  ──┼─► live_ingestion.py (ws_reconnect + TradeEvent / Decimal)
                                   │
          ┌────────────────────────┼────────────────────────┐
          ▼                        ▼                        ▼
  Kafka: trades.raw        Kafka: feed.heartbeat     Kafka: trades.dlq
  (keyed by symbol)         (keyed by exchange)     (keyed by exchange)
     │         │                     │
     │         └─────────┬───────────┘
     ▼                   ▼
cg_s3_parquet_lake   cg_postgres_etl
(s3_archiver.py)     (etl_postgres.py)
 • 5k trades / 300s   • raw_trades_staging dedupe (ON CONFLICT DO NOTHING)
 • Snappy Parquet     • Event-time 1m OHLCV/VWAP → fact_ohlcv_1m
   → S3 lake          • 60s silence & 15m candle audit → ingestion_gaps
                      • 60s metrics flush → etl_operational_metrics
                                │
             ┌──────────────────┴──────────────────┐
             ▼                                     ▼
       gap_healer.py                       spread_alerter.py
  • Reads OPEN gaps                   • Joins Coinbase & Kraken in fact_ohlcv_1m
  • Coinbase (300/req)                • Upserts fact_cross_exchange_spreads_1m
  • Kraken (720m cap)                 • Evaluates spread >50 bps, silence >3m, DLQ
  • Upserts fact_ohlcv_1m             • 15m per-alert cooldown → AWS SNS email
```

---

## What ClearTick Actually Does

### 1. Resilient Exchange Ingestion (`src/cleartick/producer/`)
- **Concurrent WebSocket clients:** `live_ingestion.py` runs `coinbase_client.py` (`wss://ws-feed.exchange.coinbase.com`, `matches` + `heartbeat`) and `kraken_client.py` (`wss://ws.kraken.com/v2`, `trade` channel with `snapshot: False`) independently via `asyncio.gather()`, so a drop on one exchange does not take down the other.
- **Automatic reconnect with exponential backoff:** `ws_reconnect.py` wraps both streams and reconnects on recoverable disconnects/network errors (`WebSocketException`, `OSError`, `TimeoutError`), backing off from `2s → 4s → 8s → 16s` up to a `30s` cap and resetting back to `2s` once a frame arrives. `asyncio.CancelledError` and `InvalidURI` are re-raised instead of retried forever.
- **Strict event contract & normalization:** `normalization.py` maps Kraken pairs (`BTC/USD` → `BTC-USD`, etc.) and flips Coinbase's maker `side` into the aggressor side (`buy`/`sell`). Valid trades become `TradeEvent` models (`schemas.py`) with `Decimal` prices/quantities and UTC timestamps.
- **Dead-letter routing (`trades.dlq`):** Malformed JSON frames, non-object payloads, and Pydantic/normalization errors are sent to `trades.dlq` (keyed by exchange, with `error_type`, `error_message`, `failed_at`, and `raw_payload`) instead of crashing the stream or polluting `trades.raw`. Valid sibling trades in a Kraken batch still publish normally.
- **Idempotent Kafka writes:** `kafka_producer.py` uses `AIOKafkaProducer` with `acks="all"` and `enable_idempotence=True`, keying `trades.raw` by `symbol` and `feed.heartbeat` / `trades.dlq` by `exchange`.

### 2. PostgreSQL ETL, Gap Detection & Metrics (`src/cleartick/consumers/etl_postgres.py`)
- **Deduplication before aggregation:** Consumer group `cg_postgres_etl` reads `trades.raw` and `feed.heartbeat` with `enable.auto.commit=False`. Each trade inserts into `raw_trades_staging` (`PRIMARY KEY (exchange, symbol, trade_id)`, `ON CONFLICT DO NOTHING`). Only newly inserted rows (`rowcount == 1`) trigger `recompute_ohlcv_candle()`.
- **Event-time OHLCV/VWAP recomputation:** Candles in `fact_ohlcv_1m` are computed directly in PostgreSQL ordered by `(event_ts, trade_id)`. If a delayed trade arrives for an earlier minute, that bucket's Open, High, Low, Close, Volume, VWAP, and trade count are recalculated accurately.
- **DB-first commit ordering:** PostgreSQL commits before Kafka offsets commit. On a DB error, the transaction rolls back and offsets stay uncommitted so Kafka replays the message on restart.
- **Gap detection & idle candle finalization:**
  - Tracks `feed.heartbeat` timestamps and writes a `HEARTBEAT_TIMEOUT` ticket into `ingestion_gaps` once a feed stays silent past 60 seconds and recovers.
  - Every 15 minutes (`900s`), audits the trailing 60 closed minutes per stream and creates non-overlapping `RECON_MISSING_BAR` tickets for missing buckets (skipping buckets already covered by `OPEN`, `NO_TRADES_IN_WINDOW`, or `OUT_OF_RETENTION` tickets).
  - Finalizes quiet candles every `15s` past a 10-second watermark when streams go idle.
- **Operational metrics & staging cleanup:** Every `60s`, persists `events_processed`, `events_per_sec`, `duplicates_dropped`, `avg_lag_ms`, `p95_ingestion_lag_ms`, and `late_event` to `etl_operational_metrics` (also running `ensure_etl_metrics_schema()` on startup), and prunes `raw_trades_staging` rows older than 24 hours once per hour.

### 3. Cold S3 Parquet Archiver (`src/cleartick/consumers/s3_archiver.py`)
- Consumer group `cg_s3_parquet_lake` reads `trades.raw` independently from the PostgreSQL ETL.
- Buffers up to `5,000` trades or `300` seconds, serializes with PyArrow (Snappy compression), uploads to `s3://<S3_BUCKET_NAME>/raw/trades/exchange=<exchange>/date=<yyyy-mm-dd>/hour=<hh>/part-<ns>.parquet`, and commits Kafka offsets only after S3 returns HTTP 200.

### 4. Gap Backfill & Cross-Exchange Alerting (`src/cleartick/reconciler/`)
- **REST gap healer (`gap_healer.py`):** Single-pass worker for `OPEN` rows in `ingestion_gaps`. Paces requests at 1 call/sec (`httpx`, `15s` timeout), chunks Coinbase `/products/{id}/candles` at 300 bars/request, filters Kraken `/0/public/OHLC?interval=1` (`trade_count > 0`, `volume > 0`), and enforces Kraken's 720-minute (~12h) rolling limit by marking older gaps `OUT_OF_RETENTION`. Upserts recovered candles (`is_backfilled = TRUE`) and updates the ticket (`RESOLVED`, `NO_TRADES_IN_WINDOW`, or `OUT_OF_RETENTION`) in one transaction.
- **Spread & health alerter (`spread_alerter.py`):** Single-pass worker that joins Coinbase and Kraken bars in `fact_ohlcv_1m`, calculates `spread_bps = |coinbase_vwap - kraken_vwap| / mid_price * 10000` using `Decimal`, and upserts `fact_cross_exchange_spreads_1m` (`ALERT` if `> 50` bps, else `OK`). Checks three rules—fresh (`<= 15m`) spread `> 50` bps, exchange silence `> 3m` (ignoring old closed outages), and `dlq_count > 10`—and emails via AWS SNS with a 15-minute cooldown per alert type stored in `etl_operational_metrics` (`consumer_group = 'alert:<TYPE>'`).

---

## What ClearTick Does **Not** Do (Limitations & Design Boundaries)

Being explicit about what the code does *not* handle yet matters just as much as what it does:

- **Nothing consumes `trades.dlq` yet:** The producer publishes bad payloads to `trades.dlq`, and `spread_alerter.py` checks `dlq_count > 10` in `etl_operational_metrics`. However, no consumer reads `trades.dlq` to archive bad messages or update `dlq_count`—`etl_postgres.py` always writes `dlq_count = 0` (the column default), so the DLQ alert rule stays dormant unless `dlq_count` is updated externally.
- **Reconcilers are manual / single-pass, not daemons:** `gap_healer.py` and `spread_alerter.py` run once and exit. Neither schedules itself, and neither retries failed HTTP `429`/`503` responses or failed AWS SNS calls inside the same run—errors roll back safely and wait for an operator (or external cron/scheduler) to rerun them.
- **No raw-tick backfill & Kraken 12-hour retention ceiling:** `gap_healer.py` only backfills 1-minute summary bars into `fact_ohlcv_1m`, never raw ticks into `raw_trades_staging` or S3. Kraken's public `/0/public/OHLC` endpoint only retains the latest 720 1-minute intervals (~12 hours), so older Kraken outages cannot be recovered via REST (`OUT_OF_RETENTION`). On Coinbase REST bars, `vwap` is approximated as `(high + low + close) / 3` and `trade_count` is recorded as `0` because Coinbase's candles endpoint does not return tick counts or VWAP.
- **Deduplication & delivery guarantees have clear bounds:**
  - `raw_trades_staging` deletes rows after 24 hours, so replaying Kafka offsets older than 24 hours can reinsert old trades.
  - `s3_archiver.py` is **at-least-once**, not exactly-once: a crash after `put_object` succeeds and before `consumer.commit` completes causes those trades to be written to a new `part-<ns>.parquet` file on restart.
- **Ephemeral in-memory state on ETL restart:** `outage_start_ts`, finalized-bucket tracking, stream high-water marks, and any uncommitted `< 60s` metrics window live in memory in `etl_postgres.py` and reset if the process restarts.
- **HTTP handshake rejections on WebSocket:** `ws_reconnect.py` fails fast on `InvalidURI`, but HTTP handshake rejections (`InvalidStatus`, such as 401/403/404) are a subclass of `WebSocketException` and will keep retrying at the 30-second cap rather than stopping.
- **Architecture docs lag slightly behind the latest code:** [docs/api_limits.md](docs/api_limits.md) and [docs/failure_scenarios.md](docs/failure_scenarios.md) were written before the WebSocket reconnect and `trades.dlq` implementation commit and still describe manual WebSocket restarts in places.

---

## Tech Stack & Repository Layout

- **Python 3.14**, `pydantic`, `Decimal`, `python-dotenv`
- **Apache Kafka** (KRaft single-node), `aiokafka==0.15.0`, `confluent-kafka`, `websockets`, `httpx`
- **PostgreSQL 16** (`psycopg[binary]`), **PyArrow** (Snappy Parquet), **AWS S3 & SNS** (`boto3`)
- **Docker Compose**, `pytest`, **GitHub Actions** ([.github/workflows/ci.yml](.github/workflows/ci.yml))

```text
cleartick/
├── .github/workflows/ci.yml               # Runs the 6 offline unit test suites on push/PR to main
├── docker/docker-compose.yml              # Kafka (KRaft) + PostgreSQL 16
├── docs/
│   ├── api_limits.md                      # Exchange REST limits, pacing & retention notes
│   ├── failure_scenarios.md               # Failure modes & recovery boundaries
│   └── proof/
│       └── benchmark_results.md           # Sustained run & replay verification evidence
├── sql/
│   ├── 01_create_tables.sql               # Core 5-table schema
│   ├── 02_analytics_queries.sql           # 5 analytical SQL queries (volatility, spreads, lag, backfill)
│   └── 03_add_etl_metrics_columns.sql     # Idempotent migration for avg_lag_ms & late_event
├── src/cleartick/
│   ├── consumers/
│   │   ├── etl_postgres.py                # Hot ETL, 1m OHLCV, gap detection & 60s metrics flush
│   │   └── s3_archiver.py                 # Batched S3 Parquet archiver
│   ├── producer/
│   │   ├── coinbase_client.py             # Coinbase WS trade & heartbeat handler
│   │   ├── kafka_producer.py              # Async producer (trades.raw, feed.heartbeat, trades.dlq)
│   │   ├── kraken_client.py               # Kraken v2 WS trade & heartbeat handler
│   │   ├── live_ingestion.py              # Concurrent Coinbase + Kraken entrypoint
│   │   ├── normalization.py               # Exchange payload → TradeEvent normalization
│   │   ├── schemas.py                     # Pydantic TradeEvent model
│   │   └── ws_reconnect.py                # Exponential backoff loop & malformed-JSON DLQ routing
│   └── reconciler/
│       ├── gap_healer.py                  # Single-pass REST 1m candle backfill worker
│       └── spread_alerter.py              # Cross-exchange spread calculation & SNS alerter
├── tests/
│   ├── test_etl_metrics.py                # Unit tests for ETL operational metrics persistence
│   ├── test_kafka_producer.py             # Integration test (requires live Kafka)
│   ├── test_kraken_normalization.py       # Unit tests for Kraken normalization
│   ├── test_normalization.py              # Unit tests for Coinbase normalization
│   ├── test_postgres_integration.py       # Integration tests (requires cleartick_test DB)
│   ├── test_producer_resilience.py        # Unit tests for WS backoff & DLQ routing
│   ├── test_schemas.py                    # Unit tests for TradeEvent validation
│   └── test_spread_alerter.py             # Unit tests for spread math, rules & cooldowns
├── .env.example                           # Required environment variables
├── requirements.txt                       # Python dependencies
├── sustained_run.txt                      # UTC start/end timestamps of the 30.34m sustained run
└── replay_evidence.txt                    # Captured ETL stdout during the Kafka replay test
```

---

## Verified Benchmark & Replay Results

Details and formulas are in [docs/proof/benchmark_results.md](docs/proof/benchmark_results.md) (backed by [sustained_run.txt](sustained_run.txt) and [replay_evidence.txt](replay_evidence.txt)):

- **30-Minute Sustained Run (`2026-12-08T15:27:23.5273879Z` to `2026-12-08T15:57:44.0104397Z`):**
  - **Duration:** `1820.483` seconds (`30.34` minutes)
  - **Persisted trades:** `124,651` rows in `raw_trades_staging` (`68.47 trades/sec` average)
  - **p95 event-to-ingestion delay (`ingested_ts - event_ts`):** `1605.44 ms` *(measures exchange timestamp to producer ingestion timestamp, **not** historical Kafka consumer lag, which was not recorded during that run)*
- **Duplicate Replay Verification (Kafka offset reset to `2026-12-08T15:52:00Z`):**
  - **Replayed messages dropped as duplicates:** `21,600` (`8,092 + 8,699 + 4,809` across the active `ETL Metrics` intervals in `replay_evidence.txt`; `0` new rows inserted)
  - **`fact_ohlcv_1m` (`15:27`–`15:57 UTC`) before and after replay:** `186` candles, volume `76289.93953013`, trade count `127762` (unchanged)
  - **Final `cg_postgres_etl` Kafka lag:** `0` across all partitions

---

## Running Locally

### 1. Virtual Environment & Configuration (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
```

Fill in `.env` using [.env.example](.env.example): `POSTGRES_PASSWORD` (matches `local_dev_password` in `docker/docker-compose.yml`), `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`, `S3_BUCKET_NAME`, and `SNS_TOPIC_ARN`.

### 2. Start Kafka & PostgreSQL

```powershell
docker compose -f docker/docker-compose.yml up -d
```

When starting with a **fresh** PostgreSQL volume, Docker automatically initializes all five tables from [sql/01_create_tables.sql](sql/01_create_tables.sql). If you already have an older persistent volume from before the metrics update, apply [sql/03_add_etl_metrics_columns.sql](sql/03_add_etl_metrics_columns.sql) (note that `etl_postgres.py` also runs `ensure_etl_metrics_schema()` idempotently at startup).

### 3. Run the Workers

Start the long-running processes in separate terminals:

```powershell
# Terminal 1: Coinbase & Kraken live WebSocket ingestion
python -m src.cleartick.producer.live_ingestion

# Terminal 2: PostgreSQL ETL, candle aggregation, gap detection & metrics
python -m src.cleartick.consumers.etl_postgres

# Terminal 3: Batched S3 Parquet archiver (optional; needs S3 credentials & bucket)
python -m src.cleartick.consumers.s3_archiver
```

Run the single-pass reconcilers manually or on a schedule:

```powershell
# Backfill OPEN gaps from Coinbase/Kraken REST APIs
python -m src.cleartick.reconciler.gap_healer

# Compute cross-exchange spreads and send cooldown-protected SNS alerts
python -m src.cleartick.reconciler.spread_alerter
```

### 4. Tests

```powershell
# Offline unit tests (same 6 files run in GitHub Actions CI)
python -m pytest -v tests/test_schemas.py tests/test_normalization.py tests/test_kraken_normalization.py tests/test_spread_alerter.py tests/test_etl_metrics.py tests/test_producer_resilience.py

# PostgreSQL integration tests (requires a `cleartick_test` database with sql/01_create_tables.sql applied)
python -m pytest -v tests/test_postgres_integration.py

# Kafka producer test (requires a running Kafka broker at localhost:9092)
python -m pytest -v tests/test_kafka_producer.py
```

---

## Future Improvements

1. **Dedicated `trades.dlq` Consumer & Live DLQ Tracking:** Add a lightweight consumer that drains `trades.dlq`, stores or alerts on malformed payloads (e.g., PostgreSQL DLQ table or S3 quarantine prefix), and updates `dlq_count` in `etl_operational_metrics` so `spread_alerter.py`'s `dlq_count > 10` check is wired end-to-end.
2. **Scheduled Reconcilers & Bounded In-Run Retries:** Run `gap_healer.py` and `spread_alerter.py` on a recurring schedule (cron, systemd timer, or Task Scheduler) and add jittered retries for transient HTTP `429`/`5xx` and SNS throttling errors instead of failing the pass on the first error.
3. **Graceful Metrics Flush & Persistent Watermarks:** Flush any partial `< 60s` metrics window on `SIGINT`/`SIGTERM` in `etl_postgres.py` and persist `outage_start_ts` / stream high-water marks so restarts don't lose active outage state.
4. **Fail-Fast WebSocket Auth/Endpoint Errors:** Treat permanent `InvalidStatus` WebSocket rejections (401/403/404) as fatal rather than retrying every 30 seconds indefinitely.
5. **Idempotent S3 Part Naming & Longer Dedupe Lookback:** Derive deterministic S3 Parquet keys from Kafka partition/offset ranges (`<partition>-<start_offset>-<end_offset>.parquet`) so replays overwrite cleanly instead of writing duplicate files, and keep a lightweight key index if deduplication beyond 24 hours is needed.
6. **Sync Reference Docs with Latest Producer Behavior:** Refresh [docs/failure_scenarios.md](docs/failure_scenarios.md) and [docs/api_limits.md](docs/api_limits.md) to reflect automatic WebSocket reconnect/backoff and `trades.dlq` routing.
