# ClearTick

ClearTick is a real-time cryptocurrency market data ETL pipeline that ingests live trades from **Coinbase** and **Kraken** across **`BTC-USD`**, **`ETH-USD`**, and **`SOL-USD`**, streams normalized events through **Apache Kafka**, computes deduplicated 1-minute OHLCV/VWAP candles in **PostgreSQL**, archives raw trades to **AWS S3** as Snappy-compressed Parquet, detects and backfills candle gaps via exchange REST APIs, and monitors cross-exchange spreads with **AWS SNS** email alerts.

---

## Architecture & Data Flow

```text
Coinbase WS (matches, heartbeat) ──┐
Kraken v2 WS (trade, heartbeat)  ──┼─► live_ingestion.py (TradeEvent / Decimal)
                                   │
                    ┌──────────────┴──────────────┐
                    ▼                             ▼
          Kafka: trades.raw            Kafka: feed.heartbeat
         (keyed by symbol)             (keyed by exchange)
           │             │                        │
           │             └────────────┬───────────┘
           ▼                          ▼
  cg_s3_parquet_lake         cg_postgres_etl
  (s3_archiver.py)           (etl_postgres.py)
   • 5k trades / 300s         • raw_trades_staging dedupe (ON CONFLICT DO NOTHING)
   • Snappy Parquet → S3      • Event-time 1m OHLCV/VWAP → fact_ohlcv_1m
                              • 60s heartbeat timeout & 15m candle audit → ingestion_gaps
                                      │
                   ┌──────────────────┴──────────────────┐
                   ▼                                     ▼
          gap_healer.py                         spread_alerter.py
  • Reads OPEN tickets in ingestion_gaps        • Joins Coinbase & Kraken in fact_ohlcv_1m
  • Coinbase (300/req) & Kraken (720m cap)      • Upserts fact_cross_exchange_spreads_1m
  • Upserts fact_ohlcv_1m (is_backfilled=TRUE)  • Checks spread >50 bps, silence >3m, DLQ
                                                • 15m per-alert cooldown → AWS SNS
```

### Implemented Components
- **Producer (`src/cleartick/producer/`)**: Connects to Coinbase (`wss://ws-feed.exchange.coinbase.com`) and Kraken (`wss://ws.kraken.com/v2`), normalizes payloads into the Pydantic `TradeEvent` schema using `Decimal` and UTC timestamps, and publishes to `trades.raw` and `feed.heartbeat` using `AIOKafkaProducer(acks="all", enable_idempotence=True)`.
- **Hot ETL Consumer (`src/cleartick/consumers/etl_postgres.py`, group `cg_postgres_etl`)**: Consumes `trades.raw` and `feed.heartbeat` with `enable.auto.commit=False`, deduplicates trades in `raw_trades_staging`, recomputes 1-minute candles in `fact_ohlcv_1m` by `event_ts` (handling late/out-of-order trades), commits PostgreSQL before committing Kafka offsets, runs hourly 24-hour staging cleanup, tracks 60-second feed silence (`HEARTBEAT_TIMEOUT`), and audits the trailing 60 closed minutes every 15 minutes (`RECON_MISSING_BAR`).
- **Cold Parquet Archiver (`src/cleartick/consumers/s3_archiver.py`, group `cg_s3_parquet_lake`)**: Independently consumes `trades.raw`, batches up to 5,000 trades or 300 seconds, writes Snappy-compressed Parquet via PyArrow (`raw/trades/exchange=<exchange>/date=<yyyy-mm-dd>/hour=<hh>/part-<ns>.parquet`), uploads to S3, and commits Kafka offsets after HTTP 200.
- **Self-Healing Backfill Worker (`src/cleartick/reconciler/gap_healer.py`)**: Single-pass worker that reads `OPEN` rows in `ingestion_gaps`, fetches 1-minute REST candles via `httpx` with 1.0-second pacing, upserts into `fact_ohlcv_1m` (`is_backfilled = TRUE`), and updates ticket status (`RESOLVED`, `NO_TRADES_IN_WINDOW`, or `OUT_OF_RETENTION`) in one transaction.
- **Spread & Alert Engine (`src/cleartick/reconciler/spread_alerter.py`)**: Single-pass worker that computes `spread_bps = |coinbase_vwap - kraken_vwap| / mid_price * 10000` in exact `Decimal` math, upserts `fact_cross_exchange_spreads_1m`, evaluates spread (`> 50` bps on fresh candles), exchange silence (`> 3` minutes), and `dlq_count` (`> 10` from `etl_operational_metrics`) rules, and publishes AWS SNS alerts subject to a 15-minute cooldown per alert type in `etl_operational_metrics`.

---

## Technology Stack

- **Language & Validation:** Python 3.14, `pydantic`, `Decimal`, `python-dotenv`
- **Streaming & Networking:** Apache Kafka (KRaft mode), `aiokafka`, `confluent-kafka`, `websockets`, `httpx`
- **Database & Storage:** PostgreSQL 16 (`psycopg[binary]`), PyArrow (`pyarrow` Parquet), AWS S3 & AWS SNS (`boto3`)
- **Infrastructure, Testing & CI:** Docker Compose, `pytest`, GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml))

---

## Repository Structure

```text
cleartick/
├── .github/workflows/ci.yml               # GitHub Actions CI for unit tests
├── docker/docker-compose.yml              # Kafka (KRaft) + PostgreSQL 16
├── docs/
│   ├── api_limits.md                      # Exchange REST limits, pacing & guarantees
│   ├── failure_scenarios.md               # Verified failure modes & manual recovery boundaries
│   └── proof/
│       └── benchmark_results.md           # Sustained run & replay verification evidence
├── sql/
│   ├── 01_create_tables.sql               # Core 5-table PostgreSQL schema
│   └── 02_analytics_queries.sql           # 5 analytical SQL queries
├── src/cleartick/
│   ├── consumers/
│   │   ├── etl_postgres.py                # Hot ETL, OHLCV aggregation, heartbeat & 15m audit
│   │   └── s3_archiver.py                 # Batched S3 Parquet archiver
│   ├── producer/
│   │   ├── coinbase_client.py             # Coinbase WebSocket trade & heartbeat client
│   │   ├── kafka_producer.py              # Async Kafka producer (trades.raw, feed.heartbeat)
│   │   ├── kraken_client.py               # Kraken v2 WebSocket trade & heartbeat client
│   │   ├── live_ingestion.py              # Runs Coinbase and Kraken ingestion concurrently
│   │   ├── normalization.py               # Exchange payload normalization to TradeEvent
│   │   └── schemas.py                     # Pydantic TradeEvent contract
│   └── reconciler/
│       ├── gap_healer.py                  # REST 1m candle backfill worker
│       └── spread_alerter.py              # Cross-exchange spread calculation & SNS alerter
├── tests/
│   ├── test_kafka_producer.py             # Integration test (requires live Kafka)
│   ├── test_kraken_normalization.py       # Unit tests for Kraken normalization
│   ├── test_normalization.py              # Unit tests for Coinbase normalization
│   ├── test_postgres_integration.py       # Integration tests (requires cleartick_test DB)
│   ├── test_schemas.py                    # Unit tests for TradeEvent validation
│   └── test_spread_alerter.py             # Unit tests for spread math, rules & cooldowns
├── .env.example                           # Environment variable template
├── requirements.txt                       # Python dependencies
├── sustained_run.txt                      # Recorded UTC bounds of the 30.34m sustained run
└── replay_evidence.txt                    # Captured ETL stdout from the Kafka replay test
```

---

## Engineering Highlights

- **Normalized Financial Contract:** All trades normalize into `TradeEvent` with strict `Decimal` pricing/quantities, UTC timestamps, Coinbase maker-to-aggressor `side` inversion, and Kraken `BTC/USD` → `BTC-USD` symbol mapping.
- **Durable Staging Deduplication:** `raw_trades_staging` enforces `PRIMARY KEY (exchange, symbol, trade_id)` with `ON CONFLICT DO NOTHING`. Candle recomputation (`recompute_ohlcv_candle()`) runs only when a new trade row is inserted (`rowcount == 1`), and Kafka offsets commit only after PostgreSQL commits.
- **Event-Time OHLCV Recomputation:** Candles are aggregated directly in PostgreSQL (`ORDER BY event_ts ASC/DESC, trade_id ASC/DESC`), ensuring late-arriving trades within a minute bucket update Open/Close/High/Low/Volume/VWAP accurately (verified in [tests/test_postgres_integration.py](tests/test_postgres_integration.py)).
- **Bounded Self-Healing & Honest Statuses:** `gap_healer.py` chunks Coinbase requests at 300 candles/call with 1-second pacing, enforces Kraken's 720-minute (~12-hour) retention cutoff, and marks unrecoverable or quiet windows as `OUT_OF_RETENTION` or `NO_TRADES_IN_WINDOW` rather than retrying indefinitely.
- **Automated Testing & Documented Boundaries:** Unit tests run in GitHub Actions without external services, PostgreSQL integration tests target an isolated `cleartick_test` database, and [docs/api_limits.md](docs/api_limits.md) and [docs/failure_scenarios.md](docs/failure_scenarios.md) document exact system limits without overclaiming zero data loss or automatic reconnects.

---

## Verified Phase 4 Benchmark Results

Full calculations and evidence logs are recorded in [docs/proof/benchmark_results.md](docs/proof/benchmark_results.md) (citing [sustained_run.txt](sustained_run.txt) and [replay_evidence.txt](replay_evidence.txt)):

- **30-Minute Sustained Run (`2026-12-08T15:27:23.5273879Z` to `2026-12-08T15:57:44.0104397Z`):**
  - Duration: **`30.34` minutes** (`1820.483` seconds)
  - Persisted trades in `raw_trades_staging` window: **`124,651`**
  - Average persisted throughput: **`68.47 trades/sec`** (`124,651 / 1820.483`)
  - p95 event-to-ingestion delay (`ingested_ts - event_ts`): **`1605.44 ms`** (measures exchange trade time to producer `TradeEvent` ingestion timestamp, **not** Kafka consumer lag; historical Kafka consumer lag was not recorded during the run)
- **Duplicate Replay Verification (offset reset to `2026-12-08T15:52:00Z`):**
  - Replayed messages dropped as duplicates: **`21,600`** (`8,092 + 8,699 + 4,809` across the three active `ETL Metrics` intervals in `replay_evidence.txt`; `0` new trades inserted)
  - `fact_ohlcv_1m` totals (`15:27`–`15:57 UTC`) before and after replay: **`186` candles**, volume **`76289.93953013`**, trade count **`127762`** (100% unchanged)
  - Final `cg_postgres_etl` Kafka consumer lag: **`0`** across all partitions
  - *Scope note:* This verifies idempotent handling in `etl_postgres.py` within `raw_trades_staging`'s 24-hour retention window; it does not claim general exactly-once processing across the entire pipeline.

---

## Documentation & SQL Links

- [Exchange API Limits & Guarantees](docs/api_limits.md)
- [Failure Scenarios & Recovery Boundaries](docs/failure_scenarios.md)
- [Benchmark & Replay Verification Results](docs/proof/benchmark_results.md)
- [PostgreSQL Schema (`sql/01_create_tables.sql`)](sql/01_create_tables.sql)
- [Analytical SQL Queries (`sql/02_analytics_queries.sql`)](sql/02_analytics_queries.sql)

---

## Setup & Running Locally

### 1. Environment Setup (Windows PowerShell)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
```

Populate `.env` with your local values (matching [.env.example](.env.example)):
- `POSTGRES_PASSWORD` (default in `docker/docker-compose.yml` is `local_dev_password`)
- `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION`
- `S3_BUCKET_NAME` (required by `s3_archiver.py`)
- `SNS_TOPIC_ARN` (required by `spread_alerter.py`)

### 2. Start Kafka & PostgreSQL

```powershell
docker compose -f docker/docker-compose.yml up -d
```

PostgreSQL initializes the 5 tables from [sql/01_create_tables.sql](sql/01_create_tables.sql) when the container starts with a fresh database volume (init scripts do not rerun automatically against an existing volume).

### 3. Run Pipeline Components

Run each streaming worker in its own terminal (with `.venv` activated):

```powershell
# Terminal 1: Live Coinbase & Kraken WebSocket producer
python -m src.cleartick.producer.live_ingestion

# Terminal 2: PostgreSQL ETL consumer (staging dedupe, 1m OHLCV, gap detection)
python -m src.cleartick.consumers.etl_postgres

# Terminal 3: Batched S3 Parquet archiver (optional; requires S3 credentials & bucket)
python -m src.cleartick.consumers.s3_archiver
```

Run single-pass reconciliation and alerting workers on demand:

```powershell
# Backfill OPEN gaps from Coinbase/Kraken REST APIs
python -m src.cleartick.reconciler.gap_healer

# Compute cross-exchange spreads and send cooldown-protected SNS alerts
python -m src.cleartick.reconciler.spread_alerter
```

### 4. Run Tests

```powershell
# Lightweight unit tests (same suite executed by GitHub Actions CI)
python -m pytest -v tests/test_schemas.py tests/test_normalization.py tests/test_kraken_normalization.py tests/test_spread_alerter.py

# PostgreSQL integration tests (requires a `cleartick_test` database with sql/01_create_tables.sql applied)
python -m pytest -v tests/test_postgres_integration.py

# Kafka producer test (requires running Kafka broker at localhost:9092)
python -m pytest -v tests/test_kafka_producer.py
```

---

## Known Limitations

- **No automatic WebSocket reconnect:** `coinbase_client.py` and `kraken_client.py` exit on socket disconnect or validation errors; `live_ingestion.py` must be restarted manually.
- **No automatic REST or SNS retries:** `gap_healer.py` and `spread_alerter.py` are single-pass workers; failed HTTP/SNS calls roll back safely without automatic retries, and an operator must rerun the worker manually to retry.
- **No zero-data-loss or general exactly-once claim:** Kraken `/0/public/OHLC` only exposes the most recent 720 1-minute intervals (~12 hours), `raw_trades_staging` retains raw trades for 24 hours for deduplication, and `s3_archiver.py` provides at-least-once S3 delivery.
