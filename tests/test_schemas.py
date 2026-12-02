import pytest
from pydantic import ValidationError
from datetime import datetime,timezone,timedelta
from decimal import Decimal
from src.cleartick.producer.schemas import TradeEvent

def test_valid_trade_event():
    event=TradeEvent(
        exchange='coinbase',
        symbol='BTC-USD',
        trade_id='1234',
        price=Decimal('50000.50'),
        quantity=Decimal('0.01'),
        side='buy',
        event_ts=datetime.now(timezone.utc),
        ingested_ts=datetime.now(timezone.utc)


    )
    assert event.symbol=='BTC-USD'
def test_negative_price_rejection():
    with pytest.raises(ValidationError):
        event=TradeEvent(
            exchange='coinbase',
            symbol='BTC-USD',
            trade_id='1234',
            price=Decimal('-1'),
            quantity=Decimal('0.01'),
            side='buy',
            event_ts=datetime.now(timezone.utc),
            ingested_ts=datetime.now(timezone.utc)

        )
def test_naive_timestamp_rejected():
    with pytest.raises(ValidationError):
        event=TradeEvent(
            exchange='coinbase',
            symbol='BTC-USD',
            trade_id='1234',
            price=Decimal('50000.50'),
            quantity=Decimal('0.01'),
            side='buy',
            event_ts=datetime(2026,12,2,12,0,0),
            ingested_ts=datetime.now(timezone.utc)


        )
def test_timestamp_converted_to_utc():
    ist = timezone(timedelta(hours=5, minutes=30))
    event_ts = datetime(2026, 12, 2, 12, 0, 0, tzinfo=ist)
    event=TradeEvent(
        exchange='coinbase',
        symbol='BTC-USD',
        trade_id='1234',
        price=Decimal('50000.50'),
        quantity=Decimal('0.01'),
        side='buy',
        event_ts=event_ts,
        ingested_ts=datetime.now(timezone.utc)
    )
    
    
    # The timestamp should be converted to UTC
    assert event.event_ts.utcoffset() == timedelta(0)

    # 12:00 IST is 06:30 UTC
    assert event.event_ts.hour == 6
    assert event.event_ts.minute == 30
def test_zero_quantity_rejected():
    with pytest.raises(ValidationError):
        event=TradeEvent(
            exchange='coinbase',
            symbol='BTC-USD',
            trade_id='1234',
            price=Decimal('50000.50'),
            quantity=Decimal('0'),
            side='buy',
            event_ts=datetime.now(timezone.utc),
            ingested_ts=datetime.now(timezone.utc)


        )


    