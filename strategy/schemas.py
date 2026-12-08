from typing import Any, Optional

from pydantic import BaseModel


class IndicatorsResponse(BaseModel):
    symbol: str
    timeframe: str
    count: int
    columns: list[str]
    rows: list[dict[str, Any]]


class LatestIndicatorResponse(BaseModel):
    symbol: str
    timeframe: str
    row: Optional[dict[str, Any]]


class LatestAllResponse(BaseModel):
    """Latest closed-candle snapshot for every configured symbol/timeframe."""

    snapshots: list[LatestIndicatorResponse]


# --------------------------------------------------
# SIGNALS
# --------------------------------------------------
 
class SignalCheck(BaseModel):
    """Enriched dataframe including the strategy's signal columns.
 
    Every row has the OHLCV + indicator columns plus:
      signal   1 long, -1 short, 0 none (evaluated on the closed candle)
      position signal shifted by one bar: what you'd actually hold on this
               candle (use this one for backtests; avoids look-ahead)
    """
 
    symbol: str
    timeframe: str
    count: int
    columns: list[str]
    rows: list[dict[str, Any]]
 
 
class SignalLatest(BaseModel):
    """Most recent closed candle with its signal, for quick checks."""
 
    symbol: str
    timeframe: str
    signal: int
    position: int
    row: dict[str, Any]

