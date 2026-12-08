
import asyncio

from pydantic import ValidationError
from websockets.asyncio.client import connect

from src.cleartick.producer.normalization import normalize_coinbase
from src.cleartick.producer.ws_reconnect import run_websocket_with_backoff


COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
PRODUCTS = ["BTC-USD", "ETH-USD", "SOL-USD"]


async def handle_coinbase_message(message: dict, producer):
    message_type = message.get("type")

    if message_type == "heartbeat":
        await producer.send_heartbeat("coinbase")
    elif message_type == "match":
        try:
            event = normalize_coinbase(message)
        except (ValidationError, ValueError, KeyError, TypeError, ArithmeticError) as exc:
            print(f"Invalid Coinbase match routed to DLQ: {exc}")
            await producer.send_dlq(
                "coinbase",
                type(exc).__name__,
                str(exc),
                message,
            )
            return

        await producer.send_trade(event)
        print(f"Sent Coinbase trade to Kafka: {event.symbol}")


async def coinbase_main(producer, connect_fn=connect, sleep_fn=asyncio.sleep):
    subscribe_message = {
        "type": "subscribe",
        "product_ids": PRODUCTS,
        "channels": ["matches", "heartbeat"],
    }

    await run_websocket_with_backoff(
        "Coinbase",
        COINBASE_WS_URL,
        subscribe_message,
        handle_coinbase_message,
        producer,
        connect_fn=connect_fn,
        sleep_fn=sleep_fn,
    )
