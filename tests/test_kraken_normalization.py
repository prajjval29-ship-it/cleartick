from src.cleartick.producer.normalization import normalize_kraken
from src.cleartick.producer.schemas import TradeEvent
from decimal import Decimal
import pytest

def test_valid_message():
    message = {
        "channel": "trade",
        "type": "update",
        "data": [
            {
                "symbol": "BTC/USD",
                "side": "buy",
                "price": 50000.50,
                "qty": 0.01,
                "trade_id": 12345,
                "timestamp": "2026-12-02T10:00:00.000Z"
            },
            {
                "symbol": "ETH/USD",
                "side": "sell",
                "price": 3000.25,
                "qty": 0.5,
                "trade_id": 12346,
                "timestamp": "2026-12-02T10:00:01.000Z"
            }
        ]
    }

    events = normalize_kraken(message)

    assert len(events) == 2
    assert all(isinstance(event, TradeEvent) for event in events)

    assert events[0].symbol == "BTC-USD"
    assert events[0].trade_id == "12345"
    assert events[0].price == Decimal("50000.5")
    assert events[0].quantity == Decimal("0.01")
    assert events[0].side == "buy"

    assert events[1].symbol == "ETH-USD"
    assert events[1].side == "sell"
def test_invalid_channel_error():
    message={'channel':'heartbeat'}
    with pytest.raises(ValueError):
        normalize_kraken(message)