from pydantic import BaseModel, Field, ValidationError, field_validator
from decimal import Decimal
from datetime import datetime,timezone
from typing import Literal

class TradeEvent(BaseModel):
    exchange:Literal['coinbase','kraken']
    symbol:Literal['BTC-USD','ETH-USD','SOL-USD']
    trade_id:str=Field(min_length=1)
    price:Decimal=Field(gt=0)
    quantity:Decimal=Field(gt=0)
    side:Literal['buy','sell']
    event_ts:datetime
    ingested_ts:datetime
    @field_validator('event_ts','ingested_ts')
    @classmethod
    def must_be_utc(cls,v:datetime)-> datetime:
        if v.tzinfo is None or v.utcoffset() is None:
            raise ValueError('Timestamp must be timezone-aware (UTC)')
        return v.astimezone(timezone.utc)
