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
def normalize_kraken(message:dict)->list[TradeEvent]:
    if message.get('channel')!='trade':
        raise ValueError('Not a Kraken trade message')
    if message.get('type') not in ('snapshot','update'):
        raise ValueError('Invalid Kraken trade message type')
    events=[]
    for trade in message['data']:
        ingested_ts=datetime.now(timezone.utc)
        if trade['symbol']=='BTC/USD':
            symbol='BTC-USD'
        elif trade['symbol']=='ETH/USD':
            symbol='ETH-USD'
        elif trade['symbol']=='SOL/USD':
            symbol='SOL-USD'
        else:
            raise ValueError('Invalid currency symbol')
        event=TradeEvent(
            exchange='kraken',
            symbol=symbol,
            trade_id=str(trade['trade_id']),
            price=Decimal(str(trade['price'])),
            quantity=Decimal(str(trade['qty'])),
            side=trade['side'],
            event_ts=datetime.fromisoformat(trade['timestamp'].replace('Z','+00:00')),
            ingested_ts=ingested_ts



        )
        events.append(event)
    return events
