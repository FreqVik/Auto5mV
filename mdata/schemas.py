from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, field_validator


# --------------------------------------------------
# DATAFRAMES
# --------------------------------------------------

class Candle(BaseModel):
    timestamp: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float


class OHLCVResponse(BaseModel):
    symbol: str
    timeframe: str
    count: int
    candles: list[Candle]


class LatestCandleResponse(BaseModel):
    symbol: str
    timeframe: str
    candle: Optional[Candle]


# --------------------------------------------------
# PRICES
# --------------------------------------------------

class PriceResponse(BaseModel):
    symbol: str
    price: float


class PricesResponse(BaseModel):
    prices: dict[str, float]


# --------------------------------------------------
# CONFIG
# --------------------------------------------------

class ConfigRequest(BaseModel):
    symbols: list[str]
    timeframes: Optional[dict[str, list[str]]] = None

    @field_validator("symbols")
    @classmethod
    def check_symbol_count(cls, v: list[str]) -> list[str]:
        if not (2 <= len(v) <= 3):
            raise ValueError("2-3 symbols are required")
        return v


class ConfigResponse(BaseModel):
    symbols: list[str]
    timeframes: dict[str, list[str]]
    limit: int


# --------------------------------------------------
# STATUS
# --------------------------------------------------

class SymbolTimeframeStatus(BaseModel):
    symbol: str
    timeframe: str
    rows: int
    last_candle_ts: Optional[datetime]
    last_updated_at: Optional[datetime]
    stale: bool


class StatusResponse(BaseModel):
    update_loop_alive: bool
    entries: list[SymbolTimeframeStatus]


class HealthResponse(BaseModel):
    status: str
    exchange_reachable: bool


# --------------------------------------------------
# SUBSCRIPTIONS / STREAMING
# --------------------------------------------------

class Channel(str, Enum):
    price = "price"
    ohlcv = "ohlcv"


class SubscriptionRequest(BaseModel):
    symbol: str
    channel: Channel
    timeframe: Optional[str] = None

    @field_validator("timeframe")
    @classmethod
    def require_timeframe_for_ohlcv(cls, v, info):
        channel = info.data.get("channel")
        if channel == Channel.ohlcv and not v:
            raise ValueError("timeframe is required for the ohlcv channel")
        return v


class SubscriptionResponse(BaseModel):
    subscription_id: str
    symbol: str
    channel: Channel
    timeframe: Optional[str] = None
    status: str


class ErrorResponse(BaseModel):
    detail: str