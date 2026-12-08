import os
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import boto3
import psycopg
from dotenv import load_dotenv


load_dotenv()

SPREAD_ALERT_THRESHOLD_BPS = Decimal("50")
SILENCE_ALERT_THRESHOLD_MINUTES = 3
DLQ_ALERT_THRESHOLD = 10
ALERT_COOLDOWN_MINUTES = 15
SPREAD_FRESHNESS_MINUTES = 15
NUMERIC_8DP = Decimal("0.00000001")
EXCHANGES = ("coinbase", "kraken")


def normalize_utc(ts):
    if ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def calculate_spread_bps(coinbase_vwap, kraken_vwap):
    """Compute |coinbase_vwap - kraken_vwap| / mid_price * 10000 using Decimal."""
    cb_vwap = Decimal(str(coinbase_vwap))
    kr_vwap = Decimal(str(kraken_vwap))

    if cb_vwap <= 0 or kr_vwap <= 0:
        raise ValueError("VWAP values must be positive to compute spread_bps")

    mid_price = (cb_vwap + kr_vwap) / Decimal("2")
    return (abs(cb_vwap - kr_vwap) / mid_price * Decimal("10000")).quantize(
        NUMERIC_8DP
    )


def compute_and_upsert_spreads(
    conn,
    spread_threshold_bps=SPREAD_ALERT_THRESHOLD_BPS,
    lookback_minutes=None,
    now_utc=None,
):
    """Join Coinbase and Kraken 1m VWAPs and upsert into fact_cross_exchange_spreads_1m."""
    eval_now = normalize_utc(now_utc or datetime.now(timezone.utc))
    threshold = Decimal(str(spread_threshold_bps))
    spread_rows = []

    try:
        with conn.cursor() as cur:
            if lookback_minutes is not None:
                cutoff = eval_now - timedelta(minutes=lookback_minutes)
                cur.execute(
                    """
                    SELECT
                        cb.symbol,
                        cb.bucket_ts,
                        cb.vwap AS coinbase_vwap,
                        kr.vwap AS kraken_vwap
                    FROM fact_ohlcv_1m cb
                    INNER JOIN fact_ohlcv_1m kr
                        ON cb.symbol = kr.symbol
                       AND cb.bucket_ts = kr.bucket_ts
                    WHERE cb.exchange = 'coinbase'
                      AND kr.exchange = 'kraken'
                      AND cb.bucket_ts >= %s
                    ORDER BY cb.bucket_ts ASC, cb.symbol ASC
                    """,
                    (cutoff,),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        cb.symbol,
                        cb.bucket_ts,
                        cb.vwap AS coinbase_vwap,
                        kr.vwap AS kraken_vwap
                    FROM fact_ohlcv_1m cb
                    INNER JOIN fact_ohlcv_1m kr
                        ON cb.symbol = kr.symbol
                       AND cb.bucket_ts = kr.bucket_ts
                    WHERE cb.exchange = 'coinbase'
                      AND kr.exchange = 'kraken'
                    ORDER BY cb.bucket_ts ASC, cb.symbol ASC
                    """
                )

            joined_rows = cur.fetchall()

            for symbol, bucket_ts, cb_vwap_raw, kr_vwap_raw in joined_rows:
                cb_vwap = Decimal(str(cb_vwap_raw))
                kr_vwap = Decimal(str(kr_vwap_raw))
                if cb_vwap <= 0 or kr_vwap <= 0:
                    continue

                spread_bps = calculate_spread_bps(cb_vwap, kr_vwap)
                status = "ALERT" if spread_bps > threshold else "OK"
                bucket_utc = normalize_utc(bucket_ts)

                cur.execute(
                    """
                    INSERT INTO fact_cross_exchange_spreads_1m (
                        symbol,
                        bucket_ts,
                        coinbase_vwap,
                        kraken_vwap,
                        spread_bps,
                        status
                    )
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (symbol, bucket_ts)
                    DO UPDATE SET
                        coinbase_vwap = EXCLUDED.coinbase_vwap,
                        kraken_vwap = EXCLUDED.kraken_vwap,
                        spread_bps = EXCLUDED.spread_bps,
                        status = EXCLUDED.status
                    """,
                    (
                        symbol,
                        bucket_utc,
                        cb_vwap,
                        kr_vwap,
                        spread_bps,
                        status,
                    ),
                )

                spread_rows.append(
                    {
                        "symbol": symbol,
                        "bucket_ts": bucket_utc,
                        "coinbase_vwap": cb_vwap,
                        "kraken_vwap": kr_vwap,
                        "spread_bps": spread_bps,
                        "status": status,
                    }
                )

        conn.commit()
        return spread_rows

    except Exception:
        conn.rollback()
        raise


def check_spread_rule(
    spread_rows,
    now_utc,
    spread_threshold_bps=SPREAD_ALERT_THRESHOLD_BPS,
    freshness_minutes=SPREAD_FRESHNESS_MINUTES,
):
    """Return latest fresh cross-exchange rows exceeding `spread_threshold_bps`."""
    eval_now = normalize_utc(now_utc)
    threshold = Decimal(str(spread_threshold_bps))
    freshness_cutoff = eval_now - timedelta(minutes=freshness_minutes)

    latest_by_symbol = {}
    for row in spread_rows:
        symbol = row["symbol"]
        bucket_ts = normalize_utc(row["bucket_ts"])
        if symbol not in latest_by_symbol or bucket_ts > latest_by_symbol[symbol]["bucket_ts"]:
            latest_by_symbol[symbol] = {**row, "bucket_ts": bucket_ts}

    breaches = []
    for symbol in sorted(latest_by_symbol):
        row = latest_by_symbol[symbol]
        if row["bucket_ts"] < freshness_cutoff:
            continue
        if row["spread_bps"] > threshold:
            breaches.append(row)

    return breaches


def check_silence_rule(
    conn,
    now_utc,
    silence_threshold_minutes=SILENCE_ALERT_THRESHOLD_MINUTES,
):
    """Detect exchanges silent for more than `silence_threshold_minutes`."""
    eval_now = normalize_utc(now_utc)
    silence_limit = timedelta(minutes=silence_threshold_minutes)

    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT exchange, MAX(bucket_ts)
                FROM fact_ohlcv_1m
                GROUP BY exchange
                """
            )
            latest_by_exchange = {
                exchange: normalize_utc(max_ts)
                for exchange, max_ts in cur.fetchall()
                if max_ts is not None
            }

            cur.execute(
                """
                SELECT exchange, gap_start_ts, gap_end_ts
                FROM ingestion_gaps
                WHERE gap_type = 'HEARTBEAT_TIMEOUT'
                  AND status = 'OPEN'
                ORDER BY gap_start_ts DESC
                """
            )
            open_timeouts = cur.fetchall()

        conn.commit()
    except Exception:
        conn.rollback()
        raise

    breaches = []
    seen_exchanges = set()

    for exchange in EXCHANGES:
        max_bucket_ts = latest_by_exchange.get(exchange)
        if max_bucket_ts is not None:
            last_activity = max_bucket_ts + timedelta(minutes=1)
            silence_duration = eval_now - last_activity
            if silence_duration > silence_limit:
                seen_exchanges.add(exchange)
                breaches.append(
                    {
                        "exchange": exchange,
                        "last_seen_ts": max_bucket_ts,
                        "silence_minutes": silence_duration.total_seconds() / 60.0,
                    }
                )

    for exchange, gap_start_ts, gap_end_ts in open_timeouts:
        if exchange in seen_exchanges:
            continue
        start_utc = normalize_utc(gap_start_ts)
        end_utc = normalize_utc(gap_end_ts) if gap_end_ts is not None else eval_now
        max_bucket_ts = latest_by_exchange.get(exchange)
        # Do not alert on a historical ended HEARTBEAT_TIMEOUT if newer candles exist.
        if (
            gap_end_ts is not None
            and max_bucket_ts is not None
            and max_bucket_ts + timedelta(minutes=1) > end_utc
        ):
            continue
        if gap_end_ts is not None and (eval_now - end_utc) > silence_limit:
            continue
        duration = end_utc - start_utc
        if duration > silence_limit:
            seen_exchanges.add(exchange)
            breaches.append(
                {
                    "exchange": exchange,
                    "last_seen_ts": start_utc,
                    "silence_minutes": duration.total_seconds() / 60.0,
                }
            )

    return breaches


def check_dlq_rule(conn, dlq_threshold=DLQ_ALERT_THRESHOLD):
    """Return highest latest dlq_count across non-alert groups if > `dlq_threshold`."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT dlq_count
                FROM (
                    SELECT DISTINCT ON (consumer_group) dlq_count
                    FROM etl_operational_metrics
                    WHERE consumer_group NOT LIKE %s
                    ORDER BY consumer_group, run_ts DESC, metric_id DESC
                ) AS latest_per_group
                ORDER BY dlq_count DESC
                LIMIT 1
                """,
                ("alert:%",),
            )
            row = cur.fetchone()
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    if not row or row[0] is None:
        return None

    dlq_count = int(row[0])
    if dlq_count > dlq_threshold:
        return dlq_count
    return None


def is_cooldown_active(
    cur,
    alert_type,
    now_utc,
    cooldown_minutes=ALERT_COOLDOWN_MINUTES,
):
    """Return True if an alert of `alert_type` was sent within `cooldown_minutes`."""
    cur.execute(
        """
        SELECT MAX(alert_last_sent_at)
        FROM etl_operational_metrics
        WHERE consumer_group = %s
          AND alert_last_sent_at IS NOT NULL
        """,
        (f"alert:{alert_type}",),
    )
    row = cur.fetchone()
    if not row or row[0] is None:
        return False

    last_sent = normalize_utc(row[0])
    return (normalize_utc(now_utc) - last_sent) < timedelta(
        minutes=cooldown_minutes
    )


def record_alert_sent(cur, alert_type, sent_at):
    sent_utc = normalize_utc(sent_at)
    cur.execute(
        """
        INSERT INTO etl_operational_metrics (
            run_ts,
            consumer_group,
            events_processed,
            duplicates_dropped,
            dlq_count,
            alert_last_sent_at
        )
        VALUES (%s, %s, 0, 0, 0, %s)
        """,
        (sent_utc, f"alert:{alert_type}", sent_utc),
    )


def send_alert_if_allowed(
    conn,
    sns_client,
    topic_arn,
    alert_type,
    subject,
    message,
    now_utc,
    cooldown_minutes=ALERT_COOLDOWN_MINUTES,
):
    """Publish SNS alert unless the 15-minute per-alert-type cooldown is active."""
    eval_now = normalize_utc(now_utc)
    try:
        with conn.cursor() as cur:
            cooldown_active = is_cooldown_active(
                cur,
                alert_type,
                eval_now,
                cooldown_minutes=cooldown_minutes,
            )
        conn.commit()

        if cooldown_active:
            print(f"Alert suppressed by {cooldown_minutes}m cooldown: {alert_type}")
            return "COOLDOWN"

        sns_client.publish(
            TopicArn=topic_arn,
            Subject=subject[:100],
            Message=message,
        )

        with conn.cursor() as cur:
            record_alert_sent(cur, alert_type, eval_now)
        conn.commit()
        print(f"Sent SNS alert: {alert_type}")
        return "SENT"

    except Exception as exc:
        conn.rollback()
        print(f"Failed to send SNS alert ({alert_type}): {exc}")
        return "ERROR"


def _format_spread_alert_message(breaches, threshold_bps, eval_now):
    lines = [
        f"ClearTick Cross-Exchange Spread Alert at {eval_now.isoformat()}",
        f"Threshold: > {threshold_bps} bps",
        "",
    ]
    for row in breaches:
        lines.append(
            f"- {row['symbol']} @ {row['bucket_ts'].isoformat()}: "
            f"coinbase_vwap={row['coinbase_vwap']}, "
            f"kraken_vwap={row['kraken_vwap']}, "
            f"spread_bps={row['spread_bps']}"
        )
    return "\n".join(lines)


def _format_silence_alert_message(breaches, threshold_minutes, eval_now):
    lines = [
        f"ClearTick Exchange Silence Alert at {eval_now.isoformat()}",
        f"Threshold: > {threshold_minutes} minutes without feed data",
        "",
    ]
    for row in breaches:
        lines.append(
            f"- {row['exchange']}: last_seen={row['last_seen_ts'].isoformat()}, "
            f"silence={row['silence_minutes']:.1f} min"
        )
    return "\n".join(lines)


def _format_dlq_alert_message(dlq_count, threshold, eval_now):
    return (
        f"ClearTick DLQ Alert at {eval_now.isoformat()}\n"
        f"Latest dlq_count={dlq_count} exceeds threshold > {threshold}."
    )


def evaluate_and_alert(
    conn,
    sns_client,
    topic_arn,
    now_utc=None,
    spread_threshold_bps=SPREAD_ALERT_THRESHOLD_BPS,
    silence_threshold_minutes=SILENCE_ALERT_THRESHOLD_MINUTES,
    dlq_threshold=DLQ_ALERT_THRESHOLD,
    cooldown_minutes=ALERT_COOLDOWN_MINUTES,
    freshness_minutes=SPREAD_FRESHNESS_MINUTES,
    lookback_minutes=None,
):
    """Compute spreads, evaluate all 3 alert rules, and send cooldown-protected SNS alerts."""
    eval_now = normalize_utc(now_utc or datetime.now(timezone.utc))

    spread_rows = compute_and_upsert_spreads(
        conn,
        spread_threshold_bps=spread_threshold_bps,
        lookback_minutes=lookback_minutes,
        now_utc=eval_now,
    )

    alert_results = {}

    # Rule (a): Cross-exchange spread > 50 bps on fresh candles
    spread_breaches = check_spread_rule(
        spread_rows,
        eval_now,
        spread_threshold_bps=spread_threshold_bps,
        freshness_minutes=freshness_minutes,
    )
    if spread_breaches:
        alert_results["SPREAD_DIVERGENCE"] = send_alert_if_allowed(
            conn,
            sns_client,
            topic_arn,
            "SPREAD_DIVERGENCE",
            "[ClearTick ALERT] Cross-Exchange Spread Threshold Exceeded",
            _format_spread_alert_message(
                spread_breaches,
                spread_threshold_bps,
                eval_now,
            ),
            eval_now,
            cooldown_minutes=cooldown_minutes,
        )

    # Rule (b): Exchange silence > 3 minutes
    silence_breaches = check_silence_rule(
        conn,
        eval_now,
        silence_threshold_minutes=silence_threshold_minutes,
    )
    if silence_breaches:
        alert_results["FEED_SILENCE"] = send_alert_if_allowed(
            conn,
            sns_client,
            topic_arn,
            "FEED_SILENCE",
            "[ClearTick ALERT] Exchange Feed Silence > 3 Minutes",
            _format_silence_alert_message(
                silence_breaches,
                silence_threshold_minutes,
                eval_now,
            ),
            eval_now,
            cooldown_minutes=cooldown_minutes,
        )

    # Rule (c): DLQ bad-message count exceeds threshold
    dlq_count = check_dlq_rule(conn, dlq_threshold=dlq_threshold)
    if dlq_count is not None:
        alert_results["DLQ_THRESHOLD"] = send_alert_if_allowed(
            conn,
            sns_client,
            topic_arn,
            "DLQ_THRESHOLD",
            "[ClearTick ALERT] DLQ Bad-Message Threshold Exceeded",
            _format_dlq_alert_message(dlq_count, dlq_threshold, eval_now),
            eval_now,
            cooldown_minutes=cooldown_minutes,
        )

    return {
        "spreads_upserted": len(spread_rows),
        "alerts": alert_results,
    }


def main():
    load_dotenv()

    topic_arn = os.getenv("SNS_TOPIC_ARN")
    if not topic_arn or topic_arn == "your_sns_topic_arn":
        raise ValueError("SNS_TOPIC_ARN is missing from your .env file")

    aws_region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
    sns_client = boto3.client("sns", region_name=aws_region)

    db_config = {
        "host": "127.0.0.1",
        "port": 5432,
        "dbname": "cleartick",
        "user": "cleartick_user",
        "password": os.getenv("POSTGRES_PASSWORD"),
    }

    with psycopg.connect(**db_config) as conn:
        result = evaluate_and_alert(conn, sns_client, topic_arn)
        print(
            f"Spread alerter finished: "
            f"spreads_upserted={result['spreads_upserted']}, "
            f"alerts={result['alerts']}"
        )


if __name__ == "__main__":
    main()
