
import time
import json
import os
import psycopg
from datetime import timedelta, datetime, timezone
from decimal import Decimal
from confluent_kafka import Consumer
from dotenv import load_dotenv

from src.cleartick.producer.schemas import TradeEvent


load_dotenv()


EXCHANGE_SYMBOLS = {
    "coinbase": ["BTC-USD", "ETH-USD", "SOL-USD"],
    "kraken": ["BTC-USD", "ETH-USD", "SOL-USD"],
}


def insert_heartbeat_gap_tickets(
    cur,
    exchange,
    gap_start_ts,
    gap_end_ts,
):
    """Insert one heartbeat-outage ticket per symbol, idempotently."""
    for symbol in EXCHANGE_SYMBOLS[exchange]:
        cur.execute(
            """
            INSERT INTO ingestion_gaps (
                exchange,
                symbol,
                gap_type,
                gap_start_ts,
                gap_end_ts,
                status
            )
            SELECT %s, %s, 'HEARTBEAT_TIMEOUT', %s, %s, 'OPEN'
            WHERE NOT EXISTS (
                SELECT 1
                FROM ingestion_gaps
                WHERE exchange = %s
                  AND symbol = %s
                  AND gap_type = 'HEARTBEAT_TIMEOUT'
                  AND gap_start_ts = %s
            )
            """,
            (
                exchange,
                symbol,
                gap_start_ts,
                gap_end_ts,
                exchange,
                symbol,
                gap_start_ts,
            ),
        )


def _normalize_utc(ts):
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def group_consecutive_buckets(missing_buckets):
    """Group sorted 1-minute bucket timestamps into [start, end) UTC windows."""
    if not missing_buckets:
        return []

    normalized = sorted(
        _normalize_utc(ts).replace(second=0, microsecond=0)
        for ts in missing_buckets
    )

    windows = []
    window_start = normalized[0]
    prev_bucket = normalized[0]

    for bucket_ts in normalized[1:]:
        if bucket_ts == prev_bucket:
            continue
        if bucket_ts - prev_bucket == timedelta(minutes=1):
            prev_bucket = bucket_ts
        else:
            windows.append((window_start, prev_bucket + timedelta(minutes=1)))
            window_start = bucket_ts
            prev_bucket = bucket_ts

    windows.append((window_start, prev_bucket + timedelta(minutes=1)))
    return windows


def audit_missing_candles(conn, now_utc=None):
    """Audit closed 1-minute buckets over the last hour and open gap tickets."""
    audit_now = _normalize_utc(now_utc or datetime.now(timezone.utc))
    # Align with the 10-second watermark so in-flight or just-ended minutes
    # still waiting for late trades are not flagged prematurely.
    latest_closed_bucket = (
        audit_now - timedelta(minutes=1, seconds=10)
    ).replace(second=0, microsecond=0)
    lookback_start = latest_closed_bucket - timedelta(minutes=59)

    tickets_created = 0

    try:
        with conn.cursor() as cur:
            for exchange, symbols in EXCHANGE_SYMBOLS.items():
                for symbol in symbols:
                    cur.execute(
                        """
                        SELECT MIN(bucket_ts)
                        FROM fact_ohlcv_1m
                        WHERE exchange = %s
                          AND symbol = %s
                        """,
                        (exchange, symbol),
                    )
                    row = cur.fetchone()
                    earliest_bucket = row[0] if row else None

                    if earliest_bucket is None:
                        continue

                    earliest_utc = _normalize_utc(earliest_bucket).replace(
                        second=0, microsecond=0
                    )
                    effective_start = max(lookback_start, earliest_utc)

                    if effective_start > latest_closed_bucket:
                        continue

                    cur.execute(
                        """
                        SELECT gs.bucket_ts
                        FROM generate_series(
                            %s::timestamptz,
                            %s::timestamptz,
                            INTERVAL '1 minute'
                        ) AS gs(bucket_ts)
                        WHERE NOT EXISTS (
                            SELECT 1
                            FROM fact_ohlcv_1m f
                            WHERE f.exchange = %s
                              AND f.symbol = %s
                              AND f.bucket_ts = gs.bucket_ts
                        )
                          AND NOT EXISTS (
                            SELECT 1
                            FROM ingestion_gaps g
                            WHERE g.exchange = %s
                              AND g.symbol = %s
                              AND g.status IN (
                                  'OPEN',
                                  'NO_TRADES_IN_WINDOW',
                                  'OUT_OF_RETENTION'
                              )
                              AND g.gap_start_ts < gs.bucket_ts + INTERVAL '1 minute'
                              AND (
                                  g.gap_end_ts IS NULL
                                  OR g.gap_end_ts > gs.bucket_ts
                                  OR (
                                      g.gap_end_ts = g.gap_start_ts
                                      AND g.gap_end_ts >= gs.bucket_ts
                                  )
                              )
                        )
                        ORDER BY gs.bucket_ts
                        """,
                        (
                            effective_start,
                            latest_closed_bucket,
                            exchange,
                            symbol,
                            exchange,
                            symbol,
                        ),
                    )

                    missing_buckets = [
                        bucket_ts for (bucket_ts,) in cur.fetchall()
                    ]
                    for gap_start_ts, gap_end_ts in group_consecutive_buckets(
                        missing_buckets
                    ):
                        cur.execute(
                            """
                            INSERT INTO ingestion_gaps (
                                exchange,
                                symbol,
                                gap_type,
                                gap_start_ts,
                                gap_end_ts,
                                status
                            )
                            SELECT %s, %s, 'RECON_MISSING_BAR', %s, %s, 'OPEN'
                            WHERE NOT EXISTS (
                                SELECT 1
                                FROM ingestion_gaps
                                WHERE exchange = %s
                                  AND symbol = %s
                                  AND status IN (
                                      'OPEN',
                                      'NO_TRADES_IN_WINDOW',
                                      'OUT_OF_RETENTION'
                                  )
                                  AND gap_start_ts < %s
                                  AND (
                                      gap_end_ts IS NULL
                                      OR gap_end_ts > %s
                                      OR (
                                          gap_end_ts = gap_start_ts
                                          AND gap_end_ts >= %s
                                      )
                                  )
                            )
                            """,
                            (
                                exchange,
                                symbol,
                                gap_start_ts,
                                gap_end_ts,
                                exchange,
                                symbol,
                                gap_end_ts,
                                gap_start_ts,
                                gap_start_ts,
                            ),
                        )
                        if cur.rowcount == 1:
                            tickets_created += 1
                            print(
                                f"Missing-candle audit opened ticket: "
                                f"{exchange} {symbol} "
                                f"{gap_start_ts.isoformat()} -> "
                                f"{gap_end_ts.isoformat()}"
                            )

        conn.commit()
        return tickets_created

    except Exception:
        conn.rollback()
        raise


def cleanup_old_staging(conn):
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM raw_trades_staging
                WHERE ingested_ts < NOW() - INTERVAL '24 hours'
                """
            )

            deleted_rows = cur.rowcount

        conn.commit()

        if deleted_rows > 0:
            print(f"Cleaned up {deleted_rows} old staging trades")

    except Exception:
        conn.rollback()
        raise


def find_newly_eligible_buckets(
    cur,
    exchange,
    symbol,
    watermark,
    finalized_buckets,
):
    cur.execute(
        """
        SELECT bucket_ts
        FROM fact_ohlcv_1m
        WHERE exchange = %s
          AND symbol = %s
          AND bucket_ts + INTERVAL '1 minute' <= %s
        ORDER BY bucket_ts
        """,
        (exchange, symbol, watermark),
    )

    newly_eligible = []

    for (bucket_ts,) in cur.fetchall():
        bucket_key = (exchange, symbol, bucket_ts)

        if bucket_key not in finalized_buckets:
            finalized_buckets.add(bucket_key)
            newly_eligible.append(bucket_ts)

    return newly_eligible

def recompute_ohlcv_candle(cur, exchange, symbol, event_ts):
    cur.execute(
        """
        WITH candle AS (
            SELECT
                exchange,
                symbol,
                date_trunc('minute', event_ts) AS bucket_ts,

                (
                    array_agg(
                        price
                        ORDER BY event_ts ASC, trade_id ASC
                    )
                )[1] AS open_price,

                MAX(price) AS high_price,
                MIN(price) AS low_price,

                (
                    array_agg(
                        price
                        ORDER BY event_ts DESC, trade_id DESC
                    )
                )[1] AS close_price,

                SUM(quantity) AS volume,

                SUM(price * quantity)
                    / NULLIF(SUM(quantity), 0) AS vwap,

                COUNT(*) AS trade_count

            FROM raw_trades_staging

            WHERE exchange = %s
              AND symbol = %s
              AND date_trunc('minute', event_ts) =
                  date_trunc('minute', %s)

            GROUP BY
                exchange,
                symbol,
                date_trunc('minute', event_ts)
        )

        INSERT INTO fact_ohlcv_1m (
            exchange,
            symbol,
            bucket_ts,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            vwap,
            trade_count,
            is_backfilled,
            updated_at
        )

        SELECT
            exchange,
            symbol,
            bucket_ts,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            vwap,
            trade_count,
            FALSE,
            NOW()
        FROM candle

        ON CONFLICT (exchange, symbol, bucket_ts)
        DO UPDATE SET
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume,
            vwap = EXCLUDED.vwap,
            trade_count = EXCLUDED.trade_count,
            updated_at = NOW()
        """,
        (exchange, symbol, event_ts),
    )


def _compute_p95(values):
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    pos = 0.95 * (len(ordered) - 1)
    low = int(pos)
    high = min(low + 1, len(ordered) - 1)
    weight = pos - low
    return ordered[low] + weight * (ordered[high] - ordered[low])


def is_late_trade_event(
    exchange,
    symbol,
    event_ts,
    inserted,
    finalized_buckets,
    prev_watermark,
):
    """Return True when a newly inserted trade belongs to an already-finalized bucket."""
    if inserted != 1:
        return False
    trade_bucket_ts = _normalize_utc(event_ts).replace(second=0, microsecond=0)
    if (exchange, symbol, trade_bucket_ts) in finalized_buckets:
        return True
    if prev_watermark is not None:
        return trade_bucket_ts + timedelta(minutes=1) <= prev_watermark
    return False


def ensure_etl_metrics_schema(conn):
    """Idempotently add ETL metric columns for existing PostgreSQL volumes."""
    with conn.cursor() as cur:
        cur.execute(
            """
            ALTER TABLE etl_operational_metrics
                ADD COLUMN IF NOT EXISTS avg_lag_ms NUMERIC(18,8),
                ADD COLUMN IF NOT EXISTS late_event BIGINT NOT NULL DEFAULT 0
            """
        )
    conn.commit()


def persist_operational_metrics(
    conn,
    run_ts,
    consumer_group,
    events_processed,
    events_per_sec,
    duplicates_dropped,
    avg_lag_ms,
    p95_ingestion_lag_ms,
    late_event,
):
    """Persist one 60-second ETL operational metrics window transactionally."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_operational_metrics (
                    run_ts,
                    consumer_group,
                    events_processed,
                    events_per_sec,
                    duplicates_dropped,
                    p95_ingestion_lag_ms,
                    avg_lag_ms,
                    late_event
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    _normalize_utc(run_ts),
                    consumer_group,
                    events_processed,
                    Decimal(f"{events_per_sec:.8f}"),
                    duplicates_dropped,
                    Decimal(f"{p95_ingestion_lag_ms:.8f}"),
                    Decimal(f"{avg_lag_ms:.8f}"),
                    late_event,
                ),
            )
        conn.commit()
        return True
    except Exception as exc:
        conn.rollback()
        print(f"Failed to persist ETL metrics: {exc}")
        return False


def report_and_persist_metrics(
    conn,
    elapsed_seconds,
    events_processed,
    duplicates_dropped,
    late_events,
    lag_samples,
    run_ts=None,
    consumer_group="cg_postgres_etl",
):
    """Compute window metrics, print summary, and persist to etl_operational_metrics."""
    events_per_sec = (
        events_processed / elapsed_seconds if elapsed_seconds > 0 else 0.0
    )
    avg_lag_ms = sum(lag_samples) / len(lag_samples) if lag_samples else 0.0
    p95_lag_ms = _compute_p95(lag_samples)

    print(
        f"ETL Metrics | "
        f"events_per_sec={events_per_sec:.2f} | "
        f"avg_lag_ms={avg_lag_ms:.2f} | "
        f"duplicates_dropped={duplicates_dropped} | "
        f"late_event={late_events}"
    )

    return persist_operational_metrics(
        conn,
        run_ts=run_ts or datetime.now(timezone.utc),
        consumer_group=consumer_group,
        events_processed=events_processed,
        events_per_sec=events_per_sec,
        duplicates_dropped=duplicates_dropped,
        avg_lag_ms=avg_lag_ms,
        p95_ingestion_lag_ms=p95_lag_ms,
        late_event=late_events,
    )


def main():
    config = {
        "bootstrap.servers": "localhost:9092",
        "group.id": "cg_postgres_etl",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(config)
    consumer.subscribe(["trades.raw","feed.heartbeat"])

    db_config = {
        "host": "127.0.0.1",
        "port": 5432,
        "dbname": "cleartick",
        "user": "cleartick_user",
        "password": os.getenv("POSTGRES_PASSWORD"),
    }

    try:
        with psycopg.connect(**db_config) as conn:
            ensure_etl_metrics_schema(conn)
            print("PostgreSQL ETL consumer started")

            max_event_ts_by_stream = {}
            last_trade_wall_time = {}
            finalized_buckets = set()

            heartbeat_timeout_seconds = 60
            startup_time = datetime.now(timezone.utc)

            # Last timestamp at which a trade or heartbeat proved feed activity.
            last_healthy_ts = {
                "coinbase": startup_time,
                "kraken": startup_time,
            }

            # Set once when a stream first exceeds the timeout; retained until recovery.
            outage_start_ts = {
                "coinbase": None,
                "kraken": None,
            }

            heartbeat_status = {
                "coinbase": True,
                "kraken": True,
            }

            # Staging cleanup: once every hour
            last_cleanup = time.monotonic()
            cleanup_interval = 3600

            # Missing-candle audit: once every 15 minutes
            last_audit = time.monotonic()
            audit_interval = 900

            # Operational metrics: once every 60 seconds
            metrics_interval = 60
            metrics_window_start = time.monotonic()

            events_processed = 0
            duplicates_dropped = 0
            late_events = 0
            lag_samples = []

            while True:
                msg = consumer.poll(timeout=1.0)
                now_monotonic = time.monotonic()

                # 1. Periodic staging cleanup
                if now_monotonic - last_cleanup >= cleanup_interval:
                    cleanup_old_staging(conn)
                    last_cleanup = now_monotonic

                # 2. Periodic 15-minute missing-candle audit
                if now_monotonic - last_audit >= audit_interval:
                    audit_missing_candles(conn)
                    last_audit = now_monotonic

                # 3. Periodic metrics reporting
                elapsed = now_monotonic - metrics_window_start

                if elapsed >= metrics_interval:
                    report_and_persist_metrics(
                        conn,
                        elapsed_seconds=elapsed,
                        events_processed=events_processed,
                        duplicates_dropped=duplicates_dropped,
                        late_events=late_events,
                        lag_samples=lag_samples,
                    )

                    metrics_window_start = now_monotonic
                    events_processed = 0
                    duplicates_dropped = 0
                    late_events = 0
                    lag_samples = []


                # Check feed liveness on every poll using both trades and heartbeats.
                now_utc = datetime.now(timezone.utc)

                for exchange, last_seen in last_healthy_ts.items():
                    elapsed_seconds = (now_utc - last_seen).total_seconds()

                    if (
                        elapsed_seconds > heartbeat_timeout_seconds
                        and heartbeat_status[exchange]
                    ):
                        heartbeat_status[exchange] = False
                        outage_start_ts[exchange] = last_seen

                        print(
                            f"FEED TIMEOUT: {exchange} "
                            f"has had no trades or heartbeats for "
                            f"{elapsed_seconds:.0f} seconds"
                        )

                # Heartbeat fallback when Kafka has no message
                if msg is None:
                    now_utc = datetime.now(timezone.utc)

                    for stream_key, last_wall_time in last_trade_wall_time.items():
                        if now_utc - last_wall_time >= timedelta(seconds=15):
                            exchange, symbol = stream_key
                            watermark = now_utc - timedelta(seconds=10)

                            with conn.cursor() as cur:
                                newly_eligible = find_newly_eligible_buckets(
                                    cur,
                                    exchange,
                                    symbol,
                                    watermark,
                                    finalized_buckets,
                                )

                            for bucket_ts in newly_eligible:
                                print(
                                    f"Heartbeat finalized candle: "
                                    f"{exchange} {symbol} {bucket_ts}"
                                )

                    continue

                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                # Process heartbeat messages separately from trade events.
                if msg.topic() == "feed.heartbeat":
                    try:
                        heartbeat = json.loads(
                            msg.value().decode("utf-8")
                        )

                        exchange = heartbeat["exchange"]
                        if exchange not in last_healthy_ts:
                            raise ValueError(
                                f"Unknown heartbeat exchange: {exchange}"
                            )

                        received_at = datetime.now(timezone.utc)

                        if not heartbeat_status[exchange]:
                            gap_start = outage_start_ts[exchange]

                            if gap_start is not None:
                                with conn.cursor() as cur:
                                    insert_heartbeat_gap_tickets(
                                        cur,
                                        exchange,
                                        gap_start,
                                        received_at,
                                    )
                                conn.commit()

                            heartbeat_status[exchange] = True
                            outage_start_ts[exchange] = None
                            print(f"FEED RECOVERED: {exchange}")

                        last_healthy_ts[exchange] = received_at

                        # Commit DB ticket (if any) before committing the Kafka offset.
                        consumer.commit(
                            message=msg,
                            asynchronous=False,
                        )

                    except Exception as e:
                        conn.rollback()
                        print(f"Failed to process heartbeat: {e}")
                        break

                    continue

                try:
                    raw_trade = json.loads(
                        msg.value().decode("utf-8")
                    )

                    trade = TradeEvent.model_validate(raw_trade)
                    exchange = trade.exchange
                    received_at = datetime.now(timezone.utc)
                    recovering_feed = not heartbeat_status[exchange]
                    recovery_gap_start = outage_start_ts[exchange]

                    # Measure exchange event time to ingestion time delay
                    trade_lag_ms = (
                        trade.ingested_ts - trade.event_ts
                    ).total_seconds() * 1000

                    stream_key = (trade.exchange, trade.symbol)
                    prev_max_event_ts = max_event_ts_by_stream.get(stream_key)
                    prev_watermark = (
                        prev_max_event_ts - timedelta(seconds=10)
                        if prev_max_event_ts is not None
                        else None
                    )

                    if (
                        prev_max_event_ts is None
                        or trade.event_ts > prev_max_event_ts
                    ):
                        max_event_ts_by_stream[stream_key] = trade.event_ts

                    last_trade_wall_time[stream_key] = datetime.now(timezone.utc)

                    watermark = (
                        max_event_ts_by_stream[stream_key]
                        - timedelta(seconds=10)
                    )

                    # 4. Insert recovery tickets, staging trade, and recomputed candle
                    # in the same PostgreSQL transaction.
                    with conn.cursor() as cur:
                        if recovering_feed and recovery_gap_start is not None:
                            insert_heartbeat_gap_tickets(
                                cur,
                                exchange,
                                recovery_gap_start,
                                received_at,
                            )

                        cur.execute(
                            """
                            INSERT INTO raw_trades_staging (
                                exchange,
                                symbol,
                                trade_id,
                                price,
                                quantity,
                                side,
                                event_ts,
                                ingested_ts
                            )
                            VALUES (
                                %s, %s, %s, %s,
                                %s, %s, %s, %s
                            )
                            ON CONFLICT (
                                exchange,
                                symbol,
                                trade_id
                            )
                            DO NOTHING
                            """,
                            (
                                trade.exchange,
                                trade.symbol,
                                trade.trade_id,
                                trade.price,
                                trade.quantity,
                                trade.side,
                                trade.event_ts,
                                trade.ingested_ts,
                            ),
                        )

                        inserted = cur.rowcount

                        # Recompute candle only for a new trade
                        if inserted == 1:
                            recompute_ohlcv_candle(
                                cur,
                                trade.exchange,
                                trade.symbol,
                                trade.event_ts,
                            )


                    # 5. Commit PostgreSQL before committing Kafka offset
                    conn.commit()

                    # The successfully processed trade proves feed activity.
                    last_healthy_ts[exchange] = received_at
                    if recovering_feed:
                        heartbeat_status[exchange] = True
                        outage_start_ts[exchange] = None
                        print(f"FEED RECOVERED: {exchange}")

                    consumer.commit(
                        message=msg,
                        asynchronous=False,
                    )

                    # 6. Update metrics only after successful commits
                    events_processed += 1

                    if inserted == 0:
                        duplicates_dropped += 1
                    elif is_late_trade_event(
                        trade.exchange,
                        trade.symbol,
                        trade.event_ts,
                        inserted,
                        finalized_buckets,
                        prev_watermark,
                    ):
                        late_events += 1

                    lag_samples.append(trade_lag_ms)

                    # 7. Check event-time watermark
                    with conn.cursor() as cur:
                        newly_eligible = find_newly_eligible_buckets(
                            cur,
                            trade.exchange,
                            trade.symbol,
                            watermark,
                            finalized_buckets,
                        )

                    for bucket_ts in newly_eligible:
                        print(
                            f"Finalized candle: "
                            f"{trade.exchange} {trade.symbol} "
                            f"{bucket_ts}"
                        )

                    if inserted == 1:
                        print(
                            f"Inserted trade: "
                            f"{trade.exchange} "
                            f"{trade.symbol} "
                            f"{trade.trade_id}"
                        )
                    else:
                        print(
                            f"Duplicate skipped: "
                            f"{trade.exchange} "
                            f"{trade.symbol} "
                            f"{trade.trade_id}"
                        )

                except Exception as e:
                    conn.rollback()

                    print(f"Failed to process message: {e}")

                    # Do not commit past a failed message.
                    # Kafka can replay it after restart.
                    break

    except KeyboardInterrupt:
        print("Stopping consumer...")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
