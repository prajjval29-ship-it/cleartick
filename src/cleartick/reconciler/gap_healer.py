import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import httpx
import psycopg
from dotenv import load_dotenv


load_dotenv()

COINBASE_REST_CANDLES_URL = (
    "https://api.exchange.coinbase.com/products/{product_id}/candles"
)
KRAKEN_REST_OHLC_URL = "https://api.kraken.com/0/public/OHLC"

COINBASE_MAX_CANDLES_PER_REQ = 300
KRAKEN_RETENTION_MINUTES = 720
HTTP_PACE_SECONDS = 1.0
HTTP_TIMEOUT_SECONDS = 15.0
NUMERIC_8DP = Decimal("0.00000001")

KRAKEN_PAIR_MAP = {
    "BTC-USD": "BTC/USD",
    "ETH-USD": "ETH/USD",
    "SOL-USD": "SOL/USD",
}


def normalize_utc(ts):
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def floor_minute(ts):
    return normalize_utc(ts).replace(second=0, microsecond=0)


def ceil_minute(ts):
    utc_ts = normalize_utc(ts)
    floored = utc_ts.replace(second=0, microsecond=0)
    if utc_ts == floored:
        return floored
    return floored + timedelta(minutes=1)


def compute_target_window(gap_type, gap_start_ts, gap_end_ts, now_utc):
    """Return [start_bucket, end_exclusive) aligned to closed 1-minute UTC buckets."""
    current_minute = floor_minute(now_utc)
    start_bucket = floor_minute(gap_start_ts)

    if gap_end_ts is None:
        raw_end_exclusive = current_minute
    else:
        # RECON_MISSING_BAR stores half-open [start, end) on exact minute boundaries;
        # HEARTBEAT_TIMEOUT stores exact disconnect/reconnect timestamps where a
        # mid-minute end requires rounding up to cover that partial minute.
        raw_end_exclusive = max(
            start_bucket + timedelta(minutes=1),
            ceil_minute(gap_end_ts),
        )

    target_end_exclusive = min(raw_end_exclusive, current_minute)
    return start_bucket, target_end_exclusive


class RequestPacer:
    """Enforce at least `min_interval` seconds between consecutive REST calls."""

    def __init__(self, min_interval=HTTP_PACE_SECONDS, sleep_fn=time.sleep):
        self.min_interval = min_interval
        self.sleep_fn = sleep_fn
        self._last_call_ts = None

    def wait(self):
        if self._last_call_ts is not None:
            elapsed = time.monotonic() - self._last_call_ts
            remaining = self.min_interval - elapsed
            if remaining > 0:
                self.sleep_fn(remaining)
        self._last_call_ts = time.monotonic()


def _format_coinbase_iso(ts):
    return normalize_utc(ts).isoformat().replace("+00:00", "Z")


def fetch_coinbase_candles(
    client,
    symbol,
    start_bucket,
    end_exclusive,
    pacer,
):
    """Fetch 1-minute OHLCV candles from Coinbase Exchange REST in <=300-bar chunks."""
    candles_by_bucket = {}
    chunk_start = start_bucket

    while chunk_start < end_exclusive:
        chunk_last = min(
            chunk_start + timedelta(minutes=COINBASE_MAX_CANDLES_PER_REQ - 1),
            end_exclusive - timedelta(minutes=1),
        )

        pacer.wait()
        response = client.get(
            COINBASE_REST_CANDLES_URL.format(product_id=symbol),
            params={
                "granularity": 60,
                "start": _format_coinbase_iso(chunk_start),
                "end": _format_coinbase_iso(chunk_last),
            },
        )
        response.raise_for_status()
        raw_rows = response.json()

        if not isinstance(raw_rows, list):
            raise ValueError(f"Unexpected Coinbase candles payload: {raw_rows}")

        # Coinbase returns [time, low, high, open, close, volume] newest-first.
        for row in raw_rows:
            bucket_ts = datetime.fromtimestamp(int(row[0]), tz=timezone.utc)
            if not (start_bucket <= bucket_ts < end_exclusive):
                continue

            low_price = Decimal(str(row[1]))
            high_price = Decimal(str(row[2]))
            open_price = Decimal(str(row[3]))
            close_price = Decimal(str(row[4]))
            volume = Decimal(str(row[5]))

            if volume <= 0:
                continue

            # fact_ohlcv_1m requires NOT NULL for vwap and trade_count; Coinbase's
            # public candle array omits both, so use typical price and 0 trades.
            vwap = ((high_price + low_price + close_price) / Decimal("3")).quantize(
                NUMERIC_8DP
            )

            candles_by_bucket[bucket_ts] = {
                "exchange": "coinbase",
                "symbol": symbol,
                "bucket_ts": bucket_ts,
                "open_price": open_price,
                "high_price": high_price,
                "low_price": low_price,
                "close_price": close_price,
                "volume": volume,
                "vwap": vwap,
                "trade_count": 0,
            }

        chunk_start = chunk_last + timedelta(minutes=1)

    return [candles_by_bucket[ts] for ts in sorted(candles_by_bucket)]


def _extract_kraken_ohlc_rows(result_obj):
    if not isinstance(result_obj, dict):
        raise ValueError(f"Unexpected Kraken result payload: {result_obj}")

    for key, value in result_obj.items():
        if key != "last" and isinstance(value, list):
            return value

    raise ValueError(f"No candle list found in Kraken response: {result_obj}")


def fetch_kraken_candles(
    client,
    symbol,
    start_bucket,
    end_exclusive,
    pacer,
):
    """Fetch 1-minute OHLCV candles from Kraken public REST OHLC endpoint."""
    if symbol not in KRAKEN_PAIR_MAP:
        raise ValueError(f"Unsupported Kraken symbol: {symbol}")

    pair = KRAKEN_PAIR_MAP[symbol]
    since_ts = int(start_bucket.timestamp()) - 1

    pacer.wait()
    response = client.get(
        KRAKEN_REST_OHLC_URL,
        params={
            "pair": pair,
            "interval": 1,
            "since": since_ts,
        },
    )
    response.raise_for_status()
    payload = response.json()

    errors = payload.get("error") or []
    if errors:
        raise RuntimeError(f"Kraken REST API error: {errors}")

    raw_rows = _extract_kraken_ohlc_rows(payload.get("result"))
    candles_by_bucket = {}

    # Kraken returns [time, open, high, low, close, vwap, volume, count] and emits
    # zero-trade quiet minutes with count=0 and vwap="0.0"; skip zero-trade rows.
    for row in raw_rows:
        bucket_ts = datetime.fromtimestamp(int(row[0]), tz=timezone.utc)
        if not (start_bucket <= bucket_ts < end_exclusive):
            continue

        open_price = Decimal(str(row[1]))
        high_price = Decimal(str(row[2]))
        low_price = Decimal(str(row[3]))
        close_price = Decimal(str(row[4]))
        vwap = Decimal(str(row[5]))
        volume = Decimal(str(row[6]))
        trade_count = int(row[7])

        if trade_count <= 0 or volume <= 0:
            continue

        if vwap <= 0:
            vwap = ((high_price + low_price + close_price) / Decimal("3")).quantize(
                NUMERIC_8DP
            )

        candles_by_bucket[bucket_ts] = {
            "exchange": "kraken",
            "symbol": symbol,
            "bucket_ts": bucket_ts,
            "open_price": open_price,
            "high_price": high_price,
            "low_price": low_price,
            "close_price": close_price,
            "volume": volume,
            "vwap": vwap,
            "trade_count": trade_count,
        }

    return [candles_by_bucket[ts] for ts in sorted(candles_by_bucket)]


def upsert_backfilled_candles(cur, candles):
    """Idempotently upsert recovered 1-minute candles into fact_ohlcv_1m."""
    for candle in candles:
        cur.execute(
            """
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
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, TRUE, NOW()
            )
            ON CONFLICT (exchange, symbol, bucket_ts)
            DO UPDATE SET
                open_price = EXCLUDED.open_price,
                high_price = EXCLUDED.high_price,
                low_price = EXCLUDED.low_price,
                close_price = EXCLUDED.close_price,
                volume = EXCLUDED.volume,
                vwap = EXCLUDED.vwap,
                trade_count = EXCLUDED.trade_count,
                is_backfilled = TRUE,
                updated_at = NOW()
            """,
            (
                candle["exchange"],
                candle["symbol"],
                candle["bucket_ts"],
                candle["open_price"],
                candle["high_price"],
                candle["low_price"],
                candle["close_price"],
                candle["volume"],
                candle["vwap"],
                candle["trade_count"],
            ),
        )


def resolve_gap_ticket(cur, gap_id, status, rows_recovered, recovery_time_sec):
    cur.execute(
        """
        UPDATE ingestion_gaps
        SET status = %s,
            rows_recovered = %s,
            recovery_time_sec = %s
        WHERE gap_id = %s
        """,
        (
            status,
            rows_recovered,
            Decimal(f"{recovery_time_sec:.8f}"),
            gap_id,
        ),
    )


def heal_single_gap(conn, client, ticket, pacer, now_utc=None):
    """Recover one OPEN ticket atomically; leaves ticket OPEN on transient errors."""
    (
        gap_id,
        exchange,
        symbol,
        gap_type,
        gap_start_ts,
        gap_end_ts,
    ) = ticket

    started_at = time.monotonic()
    eval_now = normalize_utc(now_utc or datetime.now(timezone.utc))
    start_bucket, target_end_exclusive = compute_target_window(
        gap_type,
        gap_start_ts,
        gap_end_ts,
        eval_now,
    )

    if target_end_exclusive <= start_bucket:
        print(
            f"Skipping gap_id={gap_id} ({exchange} {symbol}): "
            f"target window has no closed 1-minute buckets yet"
        )
        return None

    candles = []
    out_of_retention = False

    if exchange == "kraken":
        retention_cutoff = floor_minute(eval_now) - timedelta(
            minutes=KRAKEN_RETENTION_MINUTES
        )
        if target_end_exclusive <= retention_cutoff:
            out_of_retention = True
        else:
            if start_bucket < retention_cutoff:
                out_of_retention = True
                fetch_start = retention_cutoff
            else:
                fetch_start = start_bucket

            candles = fetch_kraken_candles(
                client,
                symbol,
                fetch_start,
                target_end_exclusive,
                pacer,
            )
    elif exchange == "coinbase":
        candles = fetch_coinbase_candles(
            client,
            symbol,
            start_bucket,
            target_end_exclusive,
            pacer,
        )
    else:
        raise ValueError(f"Unsupported exchange in gap ticket: {exchange}")

    rows_recovered = len(candles)
    if out_of_retention:
        new_status = "OUT_OF_RETENTION"
    elif rows_recovered > 0:
        new_status = "RESOLVED"
    else:
        new_status = "NO_TRADES_IN_WINDOW"

    elapsed_sec = time.monotonic() - started_at

    with conn.cursor() as cur:
        if rows_recovered > 0:
            upsert_backfilled_candles(cur, candles)
        resolve_gap_ticket(
            cur,
            gap_id,
            new_status,
            rows_recovered,
            elapsed_sec,
        )

    conn.commit()
    print(
        f"Gap {gap_id} ({exchange} {symbol}, {gap_type}): "
        f"status={new_status}, rows_recovered={rows_recovered}, "
        f"recovery_time_sec={elapsed_sec:.3f}"
    )
    return new_status


def heal_open_gaps(conn, client, pacer=None, now_utc=None):
    """Fetch all OPEN tickets from ingestion_gaps and heal each independently."""
    active_pacer = pacer or RequestPacer()

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                gap_id,
                exchange,
                symbol,
                gap_type,
                gap_start_ts,
                gap_end_ts
            FROM ingestion_gaps
            WHERE status = 'OPEN'
            ORDER BY gap_start_ts ASC, gap_id ASC
            """
        )
        open_tickets = cur.fetchall()
    # End the read transaction before iterating per-ticket updates.
    conn.commit()

    if not open_tickets:
        print("No OPEN gap tickets found.")
        return {}

    summary = {}
    for ticket in open_tickets:
        gap_id = ticket[0]
        try:
            result_status = heal_single_gap(
                conn,
                client,
                ticket,
                active_pacer,
                now_utc=now_utc,
            )
            if result_status is not None:
                summary[result_status] = summary.get(result_status, 0) + 1
        except Exception as exc:
            conn.rollback()
            print(f"Failed to heal gap_id={gap_id} (leaving OPEN): {exc}")

    return summary


def main():
    db_config = {
        "host": "127.0.0.1",
        "port": 5432,
        "dbname": "cleartick",
        "user": "cleartick_user",
        "password": os.getenv("POSTGRES_PASSWORD"),
    }

    with psycopg.connect(**db_config) as conn:
        with httpx.Client(timeout=HTTP_TIMEOUT_SECONDS) as client:
            heal_open_gaps(conn, client)


if __name__ == "__main__":
    main()
