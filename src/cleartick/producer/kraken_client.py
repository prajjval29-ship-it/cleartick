
import json
from websockets.asyncio.client import connect

from src.cleartick.producer.normalization import normalize_kraken


KRAKEN_WS_URL = "wss://ws.kraken.com/v2"
SYMBOLS = ["BTC/USD", "ETH/USD", "SOL/USD"]


async def kraken_main(producer):
    subscribe_message = {
        "method": "subscribe",
        "params": {
            "channel": "trade",
            "symbol": SYMBOLS,
            "snapshot": False,
        },
        "req_id": 1,
    }

    async with connect(KRAKEN_WS_URL) as websocket:
        print("Connected to Kraken")
        await websocket.send(json.dumps(subscribe_message))

        while True:
            raw_message = await websocket.recv()
            message = json.loads(raw_message)

            channel = message.get("channel")

            if channel == "heartbeat":
                await producer.send_heartbeat("kraken")
                continue

            if channel != "trade":
                continue

            if message.get("type") not in ("snapshot", "update"):
                continue

            events = normalize_kraken(message)

            for event in events:
                await producer.send_trade(event)
                print(f"Sent Kraken trade to Kafka: {event.symbol}")
