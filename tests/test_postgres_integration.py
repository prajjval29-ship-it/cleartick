import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg
import pytest
from dotenv import load_dotenv

from src.cleartick.consumers.etl_postgres import (
    audit_missing_candles,
    find_newly_eligible_buckets,
    insert_heartbeat_gap_tickets,
    recompute_ohlcv_candle,
)

load_dotenv()


@pytest.fixture
def test_db():
    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        pytest.fail("POSTGRES_PASSWORD is missing from .env")

    conn = psycopg.connect(
        host="127.0.0.1",
        port=5432,
        dbname="cleartick_test",
        user="cleartick_user",
        password=password,
    )

    try:
        yield conn
    finally:
        conn.close()


def test_heartbeat_gap_tickets_are_idempotent(test_db):
    exchange = "coinbase"
    gap_start = datetime(2035, 1, 1, tzinfo=timezone.utc)
    gap_end = datetime(2035, 1, 1, 0, 5, tzinfo=timezone.utc)

    try:
        with test_db.cursor() as cur:
            # Clean up this test's specific timestamp before running.
            cur.execute(
                """
                DELETE FROM ingestion_gaps
                WHERE exchange = %s
                  AND gap_type = 'HEARTBEAT_TIMEOUT'
                  AND gap_start_ts = %s
                """,
                (exchange, gap_start),
            )

            insert_heartbeat_gap_tickets(
                cur,
                exchange,
                gap_start,
                gap_end,
            )

            insert_heartbeat_gap_tickets(
                cur,
                exchange,
                gap_start,
                gap_end,
            )

            cur.execute(
                """
                SELECT symbol
                FROM ingestion_gaps
                WHERE exchange = %s
                  AND gap_type = 'HEARTBEAT_TIMEOUT'
                  AND gap_start_ts = %s
                ORDER BY symbol
                """,
                (exchange, gap_start),
            )

            symbols = [row[0] for row in cur.fetchall()]

        assert symbols == ["BTC-USD", "ETH-USD", "SOL-USD"]

    finally:
        with test_db.cursor() as cur:
            cur.execute(
                """
                DELETE FROM ingestion_gaps
                WHERE exchange = %s
                  AND gap_type = 'HEARTBEAT_TIMEOUT'
                  AND gap_start_ts = %s
                """,
                (exchange, gap_start),
            )
        test_db.commit()
def test_missing_candle_audit_opens_gap_ticket(test_db):
    exchange = "coinbase"
    symbol = "BTC-USD"

    # Use a fixed historical time so the test is repeatable.
    audit_now = datetime(2035, 1, 1, 12, 0, tzinfo=timezone.utc)
    bucket_ts = audit_now - timedelta(minutes=30)
    bucket_ts = bucket_ts.replace(second=0, microsecond=0)

    try:
        with test_db.cursor() as cur:
            # Ensure the target candle is absent.
            cur.execute(
                """
                DELETE FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts = %s
                """,
                (exchange, symbol, bucket_ts),
            )

            # Add an earlier candle so the audit knows this stream has data.
            cur.execute(
                """
                INSERT INTO fact_ohlcv_1m (
                    exchange, symbol, bucket_ts,
                    open_price, high_price, low_price, close_price,
                    volume, vwap, trade_count
                )
                VALUES (
                    %s, %s, %s,
                    100, 101, 99, 100,
                    2, 100, 1
                )
                ON CONFLICT (exchange, symbol, bucket_ts)
                DO NOTHING
                """,
                (
                    exchange,
                    symbol,
                    bucket_ts - timedelta(minutes=2),
                ),
            )

        test_db.commit()

        created = audit_missing_candles(test_db, now_utc=audit_now)

        assert created >= 1

        with test_db.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM ingestion_gaps
                WHERE exchange = %s
                  AND symbol = %s
                  AND gap_type = 'RECON_MISSING_BAR'
                  AND gap_start_ts <= %s
                  AND gap_end_ts > %s
                """,
                (exchange, symbol, bucket_ts, bucket_ts),
            )

            ticket_count = cur.fetchone()[0]

        assert ticket_count == 1

    finally:
        with test_db.cursor() as cur:
            cur.execute(
                """
                DELETE FROM ingestion_gaps
                WHERE exchange = %s
                  AND symbol = %s
                  AND gap_type = 'RECON_MISSING_BAR'
                  AND gap_start_ts <= %s
                  AND gap_end_ts > %s
                """,
                (exchange, symbol, bucket_ts, bucket_ts),
            )
            cur.execute(
                """
                DELETE FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts = %s
                """,
                (exchange, symbol, bucket_ts - timedelta(minutes=2)),
            )
        test_db.commit()
def test_watermark_finalizes_only_completed_candles(test_db):
    exchange = "coinbase"
    symbol = "BTC-USD"

    eligible_bucket = datetime(
        2035, 1, 1, 12, 1, tzinfo=timezone.utc
    )
    pending_bucket = datetime(
        2035, 1, 1, 12, 2, tzinfo=timezone.utc
    )

    # Simulate max event time and the 10-second watermark.
    max_event_ts = datetime(
        2035, 1, 1, 12, 2, 20, tzinfo=timezone.utc
    )
    watermark = max_event_ts - timedelta(seconds=10)

    finalized_buckets = set()

    try:
        with test_db.cursor() as cur:
            cur.execute(
                """
                DELETE FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts IN (%s, %s)
                """,
                (
                    exchange,
                    symbol,
                    eligible_bucket,
                    pending_bucket,
                ),
            )

            for bucket_ts in (eligible_bucket, pending_bucket):
                cur.execute(
                    """
                    INSERT INTO fact_ohlcv_1m (
                        exchange, symbol, bucket_ts,
                        open_price, high_price, low_price,
                        close_price, volume, vwap, trade_count
                    )
                    VALUES (
                        %s, %s, %s,
                        100, 101, 99, 100,
                        2, 100, 1
                    )
                    """,
                    (exchange, symbol, bucket_ts),
                )

        test_db.commit()

        with test_db.cursor() as cur:
            newly_eligible = find_newly_eligible_buckets(
                cur,
                exchange,
                symbol,
                watermark,
                finalized_buckets,
            )

            repeated = find_newly_eligible_buckets(
                cur,
                exchange,
                symbol,
                watermark,
                finalized_buckets,
            )

        assert newly_eligible == [eligible_bucket]
        assert repeated == []

    finally:
        with test_db.cursor() as cur:
            cur.execute(
                """
                DELETE FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts IN (%s, %s)
                """,
                (
                    exchange,
                    symbol,
                    eligible_bucket,
                    pending_bucket,
                ),
            )
        test_db.commit()


def test_ohlcv_candle_recomputes_with_late_trade(test_db):
    exchange = "coinbase"
    symbol = "BTC-USD"
    bucket_ts = datetime(2035, 1, 1, 13, 0, 0, tzinfo=timezone.utc)

    trades = [
        (
            "test-ohlcv-100",
            Decimal("100"),
            Decimal("2"),
            bucket_ts + timedelta(seconds=20),
            bucket_ts + timedelta(seconds=21),
        ),
        (
            "test-ohlcv-110",
            Decimal("110"),
            Decimal("1"),
            bucket_ts + timedelta(seconds=40),
            bucket_ts + timedelta(seconds=41),
        ),
        (
            "test-ohlcv-95",
            Decimal("95"),
            Decimal("3"),
            bucket_ts + timedelta(seconds=50),
            bucket_ts + timedelta(seconds=51),
        ),
        (
            "test-ohlcv-105-late",
            Decimal("105"),
            Decimal("4"),
            bucket_ts + timedelta(seconds=10),
            bucket_ts + timedelta(seconds=55),
        ),
    ]
    trade_ids = [trade[0] for trade in trades]

    try:
        with test_db.cursor() as cur:
            cur.execute(
                """
                DELETE FROM raw_trades_staging
                WHERE exchange = %s
                  AND symbol = %s
                  AND trade_id = ANY(%s)
                """,
                (exchange, symbol, trade_ids),
            )
            cur.execute(
                """
                DELETE FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts = %s
                """,
                (exchange, symbol, bucket_ts),
            )

            for trade_id, price, quantity, event_ts, ingested_ts in trades:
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
                    VALUES (%s, %s, %s, %s, %s, 'buy', %s, %s)
                    """,
                    (
                        exchange,
                        symbol,
                        trade_id,
                        price,
                        quantity,
                        event_ts,
                        ingested_ts,
                    ),
                )
                recompute_ohlcv_candle(cur, exchange, symbol, event_ts)

        test_db.commit()

        with test_db.cursor() as cur:
            cur.execute(
                """
                SELECT
                    open_price,
                    high_price,
                    low_price,
                    close_price,
                    volume,
                    vwap,
                    trade_count
                FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts = %s
                """,
                (exchange, symbol, bucket_ts),
            )
            row = cur.fetchone()

        assert row is not None
        (
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            vwap,
            trade_count,
        ) = row

        assert open_price == Decimal("105")
        assert high_price == Decimal("110")
        assert low_price == Decimal("95")
        assert close_price == Decimal("95")
        assert volume == Decimal("10")
        assert vwap == Decimal("101.5")
        assert trade_count == 4

    finally:
        with test_db.cursor() as cur:
            cur.execute(
                """
                DELETE FROM raw_trades_staging
                WHERE exchange = %s
                  AND symbol = %s
                  AND trade_id = ANY(%s)
                """,
                (exchange, symbol, trade_ids),
            )
            cur.execute(
                """
                DELETE FROM fact_ohlcv_1m
                WHERE exchange = %s
                  AND symbol = %s
                  AND bucket_ts = %s
                """,
                (exchange, symbol, bucket_ts),
            )
        test_db.commit()
