import asyncio
from decimal import Decimal
from datetime import datetime,timezone
from src.cleartick.producer.schemas import TradeEvent
from src.cleartick.producer.kafka_producer import kafkaTradeProducer
import pytest

def test_send_trade_to_kafka():
    async def run_test():
        event=TradeEvent(
            exchange='coinbase',
            symbol='BTC-USD',
            trade_id='pytest-001',
            price=Decimal('50000.50'),
            quantity=Decimal('0.001'),
            side='buy',
            event_ts=datetime.now(timezone.utc),
            ingested_ts=datetime.now(timezone.utc)
        )
        producer=kafkaTradeProducer()
        try:
            await producer.start()

            metadata=await producer.send_trade(event)

            assert metadata.topic=='trades.raw'
            assert metadata.partition>=0
            assert metadata.offset>=0
        finally:
            await producer.stop()
    asyncio.run(run_test())