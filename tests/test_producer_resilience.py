import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from websockets.exceptions import ConnectionClosedError, InvalidURI
from websockets.frames import Close

from src.cleartick.producer.coinbase_client import coinbase_main
from src.cleartick.producer.kafka_producer import (
    DLQ_TOPIC,
    RAW_TRADES_TOPIC,
    kafkaTradeProducer,
)
from src.cleartick.producer.kraken_client import kraken_main


class FakeProducer:
    def __init__(self):
        self.trades = []
        self.heartbeats = []
        self.dlq_messages = []

    async def send_trade(self, event):
        self.trades.append(event)

    async def send_heartbeat(self, exchange):
        self.heartbeats.append(exchange)

    async def send_dlq(self, exchange, error_type, error_message, raw_payload):
        self.dlq_messages.append(
            {
                "exchange": exchange,
                "error_type": error_type,
                "error_message": error_message,
                "raw_payload": raw_payload,
            }
        )


class FakeWebSocket:
    def __init__(self, messages, on_empty_wait_event=None):
        self._messages = list(messages)
        self._on_empty_wait_event = on_empty_wait_event
        self.sent = []

    async def send(self, payload):
        self.sent.append(payload)

    async def recv(self):
        if not self._messages:
            if self._on_empty_wait_event is not None:
                self._on_empty_wait_event.set()
                await asyncio.Future()
            raise ConnectionClosedError(Close(1006, "closed"), None)
        item = self._messages.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


class FakeConnectContext:
    def __init__(self, outcome):
        self.outcome = outcome

    async def __aenter__(self):
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return self.outcome

    async def __aexit__(self, exc_type, exc, tb):
        return False


def test_coinbase_reconnect_exponential_backoff_cap_and_reset():
    valid_match = json.dumps(
        {
            "type": "match",
            "trade_id": 101,
            "product_id": "BTC-USD",
            "price": "50000.00",
            "size": "0.10",
            "side": "buy",
            "time": "2026-12-08T10:00:00Z",
        }
    )

    ws_ok_then_drop = FakeWebSocket([valid_match])
    sleeps = []
    producer = FakeProducer()

    async def run():
        reconnected_ready = asyncio.Event()
        ws_stop = FakeWebSocket([], on_empty_wait_event=reconnected_ready)
        # 5 failures -> backoff 2, 4, 8, 16, 30
        # 6th attempt -> receives 1 match (resets backoff to 2), then drops -> sleeps 2
        # 7th attempt -> subscribes and waits until cancelled cleanly.
        outcomes = [
            OSError("dns failure"),
            OSError("timeout 1"),
            OSError("timeout 2"),
            OSError("timeout 3"),
            OSError("timeout 4"),
            ws_ok_then_drop,
            ws_stop,
        ]

        async def fake_sleep(delay):
            sleeps.append(delay)

        task = asyncio.create_task(
            coinbase_main(
                producer,
                connect_fn=lambda _u: FakeConnectContext(outcomes.pop(0)),
                sleep_fn=fake_sleep,
            )
        )
        await asyncio.wait_for(reconnected_ready.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)
        return ws_stop

    ws_stop = asyncio.run(run())

    assert sleeps == [2, 4, 8, 16, 30, 2]
    assert len(ws_ok_then_drop.sent) == 1
    assert len(ws_stop.sent) == 1
    assert len(producer.trades) == 1


def test_fatal_invalid_uri_does_not_retry():
    attempts = 0
    sleeps = []

    def fake_connect(url):
        nonlocal attempts
        attempts += 1
        raise InvalidURI(url, "bad scheme")

    async def fake_sleep(delay):
        sleeps.append(delay)

    producer = FakeProducer()

    async def run():
        await asyncio.wait_for(
            coinbase_main(
                producer,
                connect_fn=fake_connect,
                sleep_fn=fake_sleep,
            ),
            timeout=2.0,
        )

    with pytest.raises(InvalidURI):
        asyncio.run(run())

    assert attempts == 1
    assert sleeps == []


def test_coinbase_and_kraken_reconnect_independently():
    cb_sleeps = []
    kr_sleeps = []
    producer = FakeProducer()

    async def run():
        cb_done = asyncio.Event()
        kr_done = asyncio.Event()

        cb_ws_1 = FakeWebSocket([OSError("cb drop")])
        cb_ws_2 = FakeWebSocket(
            [json.dumps({"type": "heartbeat"})],
            on_empty_wait_event=cb_done,
        )
        cb_outcomes = [cb_ws_1, cb_ws_2]

        kr_ws = FakeWebSocket(
            [
                json.dumps({"channel": "heartbeat"}),
                json.dumps({"channel": "heartbeat"}),
            ],
            on_empty_wait_event=kr_done,
        )
        kr_outcomes = [kr_ws]

        async def _record_sleep(target, delay):
            target.append(delay)

        gather_task = asyncio.gather(
            coinbase_main(
                producer,
                connect_fn=lambda _u: FakeConnectContext(cb_outcomes.pop(0)),
                sleep_fn=lambda d: _record_sleep(cb_sleeps, d),
            ),
            kraken_main(
                producer,
                connect_fn=lambda _u: FakeConnectContext(kr_outcomes.pop(0)),
                sleep_fn=lambda d: _record_sleep(kr_sleeps, d),
            ),
        )
        await asyncio.wait_for(
            asyncio.gather(cb_done.wait(), kr_done.wait()),
            timeout=2.0,
        )
        gather_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(gather_task, timeout=2.0)

    asyncio.run(run())

    assert cb_sleeps == [2]
    assert kr_sleeps == []
    assert producer.heartbeats.count("kraken") == 2
    assert producer.heartbeats.count("coinbase") == 1


def test_coinbase_routes_malformed_json_and_invalid_trade_to_dlq_without_stopping():
    bad_json = "{not valid json"
    bad_trade = json.dumps(
        {
            "type": "match",
            "trade_id": 200,
            "product_id": "BTC-USD",
            "price": "-50.00",
            "size": "0.10",
            "side": "buy",
            "time": "2026-12-08T10:00:00Z",
        }
    )
    good_trade = json.dumps(
        {
            "type": "match",
            "trade_id": 201,
            "product_id": "ETH-USD",
            "price": "3000.00",
            "size": "0.50",
            "side": "sell",
            "time": "2026-12-08T10:00:01Z",
        }
    )

    producer = FakeProducer()

    async def run():
        done = asyncio.Event()
        ws = FakeWebSocket(
            [bad_json, bad_trade, good_trade],
            on_empty_wait_event=done,
        )
        task = asyncio.create_task(
            coinbase_main(
                producer,
                connect_fn=lambda _u: FakeConnectContext(ws),
                sleep_fn=AsyncMock(),
            )
        )
        await asyncio.wait_for(done.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(run())

    assert len(producer.dlq_messages) == 2
    assert producer.dlq_messages[0]["exchange"] == "coinbase"
    assert producer.dlq_messages[0]["error_type"] == "JSONDecodeError"
    assert producer.dlq_messages[0]["raw_payload"] == bad_json
    assert producer.dlq_messages[1]["exchange"] == "coinbase"
    assert producer.dlq_messages[1]["error_type"] == "ValidationError"
    assert len(producer.trades) == 1
    assert producer.trades[0].symbol == "ETH-USD"


def test_kraken_routes_invalid_trade_to_dlq_while_publishing_valid_sibling():
    mixed_update = json.dumps(
        {
            "channel": "trade",
            "type": "update",
            "data": [
                {
                    "symbol": "BTC/USD",
                    "side": "buy",
                    "price": 50000.0,
                    "qty": 0.0,
                    "trade_id": 300,
                    "timestamp": "2026-12-08T10:00:00Z",
                },
                {
                    "symbol": "SOL/USD",
                    "side": "sell",
                    "price": 150.25,
                    "qty": 2.0,
                    "trade_id": 301,
                    "timestamp": "2026-12-08T10:00:01Z",
                },
            ],
        }
    )

    producer = FakeProducer()

    async def run():
        done = asyncio.Event()
        ws = FakeWebSocket([mixed_update], on_empty_wait_event=done)
        task = asyncio.create_task(
            kraken_main(
                producer,
                connect_fn=lambda _u: FakeConnectContext(ws),
                sleep_fn=AsyncMock(),
            )
        )
        await asyncio.wait_for(done.wait(), timeout=2.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(run())

    assert len(producer.dlq_messages) == 1
    assert producer.dlq_messages[0]["exchange"] == "kraken"
    assert producer.dlq_messages[0]["error_type"] == "ValidationError"
    assert len(producer.trades) == 1
    assert producer.trades[0].symbol == "SOL-USD"


def test_kafka_producer_send_dlq_serializes_unserializable_and_bytes():
    sent_calls = []

    class MockAIOProducer:
        async def send_and_wait(self, topic, value, key):
            sent_calls.append((topic, value, key))
            return ("ok", topic)

    async def run():
        kp = kafkaTradeProducer()
        kp.producer = MockAIOProducer()
        await kp.send_dlq("coinbase", "UnicodeDecodeError", "bad bytes", b"\xff\xfe{")
        await kp.send_dlq("kraken", "ValueError", "bad obj", object())

    asyncio.run(run())

    assert len(sent_calls) == 2
    assert all(topic == DLQ_TOPIC for topic, _, _ in sent_calls)
    assert all(topic != RAW_TRADES_TOPIC for topic, _, _ in sent_calls)

    first_payload = json.loads(sent_calls[0][1].decode("utf-8"))
    assert first_payload["exchange"] == "coinbase"
    assert first_payload["error_type"] == "UnicodeDecodeError"
    assert "failed_at" in first_payload
    assert isinstance(first_payload["raw_payload"], str)

    second_payload = json.loads(sent_calls[1][1].decode("utf-8"))
    assert second_payload["exchange"] == "kraken"
    assert "object" in second_payload["raw_payload"]
