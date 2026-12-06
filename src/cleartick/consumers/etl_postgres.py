
import time
import json
import os
import psycopg
from datetime import timedelta, datetime, timezone
from confluent_kafka import Consumer
from dotenv import load_dotenv

from src.cleartick.producer.schemas import TradeEvent


load_dotenv()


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


def main():
    config = {
        "bootstrap.servers": "localhost:9092",
        "group.id": "cg_postgres_etl",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(config)
    consumer.subscribe(["trades.raw"])

    db_config = {
        "host": "127.0.0.1",
        "port": 5432,
        "dbname": "cleartick",
        "user": "cleartick_user",
        "password": os.getenv("POSTGRES_PASSWORD"),
    }

    try:
        with psycopg.connect(**db_config) as conn:
            print("PostgreSQL ETL consumer started")

            max_event_ts_by_stream = {}
            last_trade_wall_time = {}
            finalized_buckets = set()

            # Staging cleanup: once every hour
            last_cleanup = time.monotonic()
            cleanup_interval = 3600

            # Operational metrics: once every 60 seconds
            metrics_interval = 60
            metrics_window_start = time.monotonic()

            events_processed = 0
            duplicates_dropped = 0
            lag_total_ms = 0.0
            lag_samples = 0

            while True:
                msg = consumer.poll(timeout=1.0)
                now_monotonic = time.monotonic()

                # 1. Periodic staging cleanup
                if now_monotonic - last_cleanup >= cleanup_interval:
                    cleanup_old_staging(conn)
                    last_cleanup = now_monotonic

                # 2. Periodic metrics reporting
                elapsed = now_monotonic - metrics_window_start

                if elapsed >= metrics_interval:
                    events_per_sec = events_processed / elapsed

                    avg_lag_ms = (
                        lag_total_ms / lag_samples
                        if lag_samples > 0
                        else 0.0
                    )

                    print(
                        f"ETL Metrics | "
                        f"events_per_sec={events_per_sec:.2f} | "
                        f"avg_lag_ms={avg_lag_ms:.2f} | "
                        f"duplicates_dropped={duplicates_dropped}"
                    )

                    metrics_window_start = now_monotonic
                    events_processed = 0
                    duplicates_dropped = 0
                    lag_total_ms = 0.0
                    lag_samples = 0

                # 3. Heartbeat fallback when Kafka has no message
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

                try:
                    raw_trade = json.loads(
                        msg.value().decode("utf-8")
                    )

                    trade = TradeEvent.model_validate(raw_trade)

                    # Measure exchange event time to ingestion time delay
                    trade_lag_ms = (
                        trade.ingested_ts - trade.event_ts
                    ).total_seconds() * 1000

                    stream_key = (trade.exchange, trade.symbol)

                    if (
                        stream_key not in max_event_ts_by_stream
                        or trade.event_ts > max_event_ts_by_stream[stream_key]
                    ):
                        max_event_ts_by_stream[stream_key] = trade.event_ts

                    last_trade_wall_time[stream_key] = datetime.now(timezone.utc)

                    watermark = (
                        max_event_ts_by_stream[stream_key]
                        - timedelta(seconds=10)
                    )

                    # 4. Insert into staging and recompute candle
                    with conn.cursor() as cur:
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
                            cur.execute(
                                """
                                WITH candle AS (
                                    SELECT
                                        exchange,
                                        symbol,
                                        date_trunc(
                                            'minute',
                                            event_ts
                                        ) AS bucket_ts,

                                        (
                                            array_agg(
                                                price
                                                ORDER BY event_ts ASC,
                                                         trade_id ASC
                                            )
                                        )[1] AS open_price,

                                        MAX(price) AS high_price,
                                        MIN(price) AS low_price,

                                        (
                                            array_agg(
                                                price
                                                ORDER BY event_ts DESC,
                                                         trade_id DESC
                                            )
                                        )[1] AS close_price,

                                        SUM(quantity) AS volume,

                                        SUM(price * quantity)
                                            / NULLIF(SUM(quantity), 0)
                                            AS vwap,

                                        COUNT(*) AS trade_count

                                    FROM raw_trades_staging

                                    WHERE exchange = %s
                                      AND symbol = %s
                                      AND date_trunc(
                                            'minute',
                                            event_ts
                                          ) = date_trunc(
                                            'minute',
                                            %s
                                          )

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

                                ON CONFLICT (
                                    exchange,
                                    symbol,
                                    bucket_ts
                                )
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
                                (
                                    trade.exchange,
                                    trade.symbol,
                                    trade.event_ts,
                                ),
                            )

                    # 5. Commit PostgreSQL before committing Kafka offset
                    conn.commit()

                    consumer.commit(
                        message=msg,
                        asynchronous=False,
                    )

                    # 6. Update metrics only after successful commits
                    events_processed += 1

                    if inserted == 0:
                        duplicates_dropped += 1

                    lag_total_ms += trade_lag_ms
                    lag_samples += 1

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
