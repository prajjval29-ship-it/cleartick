
import json
from datetime import datetime, timezone

from aiokafka import AIOKafkaProducer
from src.cleartick.producer.schemas import TradeEvent


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
RAW_TRADES_TOPIC = "trades.raw"
HEARTBEAT_TOPIC = "feed.heartbeat"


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

    async def stop(self):
        await self.producer.stop()
