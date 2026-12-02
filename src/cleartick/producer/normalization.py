from src.cleartick.producer.schemas import TradeEvent
from decimal import Decimal
from datetime import datetime,timezone
def normalize_coinbase(message:dict)-> TradeEvent:
    if message.get("type")!="match":
        raise ValueError("Not a Coinbase match message")
    event_ts=datetime.fromisoformat(
        message["time"].replace("Z","+00:00")

    )
    ingested_ts=datetime.now(timezone.utc)
    maker_side=message['side']
    if maker_side=='buy':
        side='sell'
    elif maker_side=='sell':
        side='buy'
    else:
        raise ValueError('Invalid Coinbase maker side')
    event=TradeEvent(
        exchange='coinbase',
        symbol=message['product_id'],
        trade_id=str(message['trade_id']),
        price=Decimal(message['price']),
        quantity=Decimal(message['size']),
        side=side,
        event_ts=event_ts,
        ingested_ts=ingested_ts
    )
    return event
