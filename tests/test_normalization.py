from src.cleartick.producer.normalization import normalize_coinbase
from src.cleartick.producer.schemas import TradeEvent
from decimal import Decimal
import pytest
def test_valid_message():
    message = {
        "type": "match",
        "trade_id": 12345,
        "product_id": "BTC-USD",
        "price": "50000.50",
        "size": "0.01",
        "side": "buy",
        "time": "2026-12-02T10:00:00.000Z"
    }

    event = normalize_coinbase(message)

    assert isinstance(event, TradeEvent)
    assert event.symbol == "BTC-USD"
    assert event.price == Decimal("50000.50")
    assert event.quantity == Decimal("0.01")
    assert event.side == "sell"  # Coinbase maker buy -> aggressor sell
    assert event.event_ts.tzinfo is not None
    assert event.ingested_ts.tzinfo is not None
def test_non_match_message_raises_error():
    message = {"type": "heartbeat"}

    with pytest.raises(ValueError):
        normalize_coinbase(message)
    