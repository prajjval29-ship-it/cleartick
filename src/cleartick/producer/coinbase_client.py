import asyncio
import json
from websockets.asyncio.client import connect
from src.cleartick.producer.normalization import normalize_coinbase
COINBASE_WS_URL="wss://ws-feed.exchange.coinbase.com"
PRODUCTS=["BTC-USD","ETH-USD","SOL-USD"]

async def coinbase_main(producer):
    subscribe_message={
        'type':'subscribe',
        'product_ids':PRODUCTS,
        'channels':['matches','heartbeat']

    }
    async with connect(COINBASE_WS_URL) as websocket:
        print('Connected to Coinbase')
        await websocket.send(json.dumps(subscribe_message))
        count=0
        while count<5:
            raw_message=await websocket.recv()
            message=json.loads(raw_message)
            if message.get('type')=='match':
                event=normalize_coinbase(message)
                
                await producer.send_trade(event)
                print(f"Sent Coinbase trade to Kafka:{event.symbol}")
                count+=1


