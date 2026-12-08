
import asyncio

from pydantic import ValidationError
from websockets.asyncio.client import connect

from src.cleartick.producer.normalization import normalize_kraken
from src.cleartick.producer.ws_reconnect import run_websocket_with_backoff


KRAKEN_WS_URL = "wss://ws.kraken.com/v2"
SYMBOLS = ["BTC/USD", "ETH/USD", "SOL/USD"]


async def handle_kraken_message(message: dict, producer):
    channel = message.get("channel")

    if channel == "heartbeat":
        await producer.send_heartbeat("kraken")
        return

    if channel != "trade":
        return

    if message.get("type") not in ("snapshot", "update"):
        return

    data = message.get("data")
    if not isinstance(data, list):
        print("Invalid Kraken trade message (missing data list) routed to DLQ")
        await producer.send_dlq(
            "kraken",
            "ValueError",
            "Kraken trade message missing list 'data'",
            message,
        )
        return

    for raw_trade in data:
        try:
            events = normalize_kraken({**message, "data": [raw_trade]})
        except (ValidationError, ValueError, KeyError, TypeError, ArithmeticError) as exc:
            print(f"Invalid Kraken trade routed to DLQ: {exc}")
            await producer.send_dlq(
                "kraken",
                type(exc).__name__,
                str(exc),
                raw_trade,
            )
            continue

        for event in events:
            await producer.send_trade(event)
            print(f"Sent Kraken trade to Kafka: {event.symbol}")


async def kraken_main(producer, connect_fn=connect, sleep_fn=asyncio.sleep):
    subscribe_message = {
        "method": "subscribe",
        "params": {
            "channel": "trade",
            "symbol": SYMBOLS,
            "snapshot": False,
        },
        "req_id": 1,
    }

    await run_websocket_with_backoff(
        "Kraken",
        KRAKEN_WS_URL,
        subscribe_message,
        handle_kraken_message,
        producer,
        connect_fn=connect_fn,
        sleep_fn=sleep_fn,
    )
