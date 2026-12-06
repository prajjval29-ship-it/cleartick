
import io
import json
import os
import time
from collections import defaultdict
from datetime import timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, TopicPartition
from dotenv import load_dotenv

from src.cleartick.producer.schemas import TradeEvent


BATCH_MAX_TRADES = 5000
BATCH_MAX_SECONDS = 300  # 5 minutes


def build_s3_key(exchange, event_ts, flush_timestamp):
    """
    Build the Hive-style S3 key using the trade's event time.
    """
    event_ts = event_ts.astimezone(timezone.utc)

    date_part = event_ts.strftime("%Y-%m-%d")
    hour_part = event_ts.strftime("%H")

    return (
        f"raw/trades/exchange={exchange}/"
        f"date={date_part}/"
        f"hour={hour_part}/"
        f"part-{flush_timestamp}.parquet"
    )


def flush_batch(batch, consumer, s3_client, bucket):
    """
    Upload all partition files first.
    Commit Kafka offsets only after every upload succeeds.
    """

    if not batch:
        return

    grouped_trades = defaultdict(list)
    offsets_by_partition = {}

    # Group records by exchange, date, and hour.
    for trade_record, topic, partition, offset in batch:
        event_ts = trade_record["event_ts"]

        group_key = (
            trade_record["exchange"],
            event_ts.strftime("%Y-%m-%d"),
            event_ts.strftime("%H"),
        )

        grouped_trades[group_key].append(trade_record)

        # Keep the highest processed offset for each partition.
        partition_key = (topic, partition)

        if (
            partition_key not in offsets_by_partition
            or offset > offsets_by_partition[partition_key]
        ):
            offsets_by_partition[partition_key] = offset

    flush_timestamp = time.time_ns()

    # Upload one Parquet file for each partition group.
    for (exchange, date_part, hour_part), records in grouped_trades.items():

        table = pa.Table.from_pylist(records)

        parquet_buffer = io.BytesIO()

        pq.write_table(
            table,
            parquet_buffer,
            compression="snappy",
        )

        parquet_buffer.seek(0)

        event_ts = records[0]["event_ts"]

        s3_key = build_s3_key(
            exchange,
            event_ts,
            flush_timestamp,
        )

        response = s3_client.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=parquet_buffer.getvalue(),
        )

        status_code = response["ResponseMetadata"]["HTTPStatusCode"]

        if status_code != 200:
            raise RuntimeError(
                f"S3 upload failed with HTTP status {status_code}: {s3_key}"
            )

        print(
            f"Uploaded {len(records)} trades to "
            f"s3://{bucket}/{s3_key}"
        )

    # All partition uploads succeeded.
    # Commit the next offset for each Kafka partition.
    commit_offsets = [
        TopicPartition(topic, partition, offset + 1)
        for (topic, partition), offset in offsets_by_partition.items()
    ]

    consumer.commit(
        offsets=commit_offsets,
        asynchronous=False,
    )

    print(
        f"Committed Kafka offsets for {len(commit_offsets)} partitions"
    )

    # Clear memory only after successful upload AND offset commit.
    batch.clear()


def main():
    load_dotenv()

    bucket = os.getenv("S3_BUCKET_NAME")

    if not bucket:
        raise ValueError(
            "S3_BUCKET is missing from your .env file"
        )

    aws_region = (
        os.getenv("AWS_REGION")
        or os.getenv("AWS_DEFAULT_REGION")
    )

    s3_client = boto3.client(
        "s3",
        region_name=aws_region,
    )

    consumer_config = {
        "bootstrap.servers": "localhost:9092",
        "group.id": "cg_s3_parquet_lake",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(consumer_config)

    consumer.subscribe(["trades.raw"])

    batch = []
    last_flush_time = time.monotonic()

    print("S3 Parquet archiver started")
    print(f"Target bucket: {bucket}")
    print("Subscribed to Kafka topic: trades.raw")

    try:
        while True:
            message = consumer.poll(timeout=1.0)

            if message is not None:
                if message.error():
                    raise RuntimeError(
                        f"Kafka consumer error: {message.error()}"
                    )

                payload = json.loads(message.value().decode("utf-8"))

                trade = TradeEvent.model_validate(payload)

                # Keep Decimal and datetime values as Python objects.
                trade_record = trade.model_dump(mode="python")

                batch.append(
                    (
                        trade_record,
                        message.topic(),
                        message.partition(),
                        message.offset(),
                    )
                )

            elapsed_seconds = time.monotonic() - last_flush_time

            should_flush = (
                len(batch) >= BATCH_MAX_TRADES
                or (
                    batch
                    and elapsed_seconds >= BATCH_MAX_SECONDS
                )
            )

            if should_flush:
                flush_batch(
                    batch,
                    consumer,
                    s3_client,
                    bucket,
                )

                last_flush_time = time.monotonic()

    except KeyboardInterrupt:
        print("Stopping S3 archiver...")

        # Safely upload remaining buffered trades.
        if batch:
            flush_batch(
                batch,
                consumer,
                s3_client,
                bucket,
            )

    finally:
        consumer.close()
        print("S3 archiver stopped")


if __name__ == "__main__":
    main()
