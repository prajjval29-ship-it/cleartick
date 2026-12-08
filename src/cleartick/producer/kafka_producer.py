
import json
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer
from src.cleartick.producer.schemas import TradeEvent


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
RAW_TRADES_TOPIC = "trades.raw"
HEARTBEAT_TOPIC = "feed.heartbeat"
DLQ_TOPIC = "trades.dlq"


class kafkaTradeProducer:
    def __init__(self):
        self.producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            acks="all",
            enable_idempotence=True,
        )

    async def start(self):
        await self.producer.start()

    async def send_trade(self, event: TradeEvent):
        value = event.model_dump_json().encode("utf-8")
        key = event.symbol.encode("utf-8")

        metadata = await self.producer.send_and_wait(
            RAW_TRADES_TOPIC,
            value=value,
            key=key,
        )
        return metadata

    async def send_heartbeat(self, exchange: str):
        heartbeat = {
            "exchange": exchange,
            "heartbeat_ts": datetime.now(timezone.utc).isoformat(),
        }

        value = json.dumps(heartbeat).encode("utf-8")
        key = exchange.encode("utf-8")

        metadata = await self.producer.send_and_wait(
            HEARTBEAT_TOPIC,
            value=value,
            key=key,
        )
        return metadata

    async def send_dlq(
        self,
        exchange: str,
        error_type: str,
        error_message: str,
        raw_payload,
    ):
        if isinstance(raw_payload, bytes):
            safe_payload = raw_payload.decode("utf-8", errors="replace")
        elif isinstance(raw_payload, (dict, list, str, int, float, bool)) or raw_payload is None:
            safe_payload = raw_payload
        else:
            safe_payload = repr(raw_payload)

        dlq_record = {
            "exchange": exchange,
            "error_type": error_type,
            "error_message": error_message,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "raw_payload": safe_payload,
        }

        value = json.dumps(dlq_record, default=str).encode("utf-8")
        key = exchange.encode("utf-8")

        metadata = await self.producer.send_and_wait(
            DLQ_TOPIC,
            value=value,
            key=key,
        )
        return metadata

    async def stop(self):
        await self.producer.stop()
