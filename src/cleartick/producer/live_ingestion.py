import asyncio
from src.cleartick.producer.kafka_producer import kafkaTradeProducer
from src.cleartick.producer.coinbase_client import coinbase_main
from src.cleartick.producer.kraken_client import kraken_main


async def main():
    producer = kafkaTradeProducer()
    await producer.start()

    try:
        await asyncio.gather(
            coinbase_main(producer),
            kraken_main(producer)
        )
    finally:
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())