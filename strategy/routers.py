"""
Read-only indicators + signals API built directly on DataFrameF.

DataFrameF only stores fully closed candles, so no filtering is needed
here. The fetcher and symbol/timeframe validation come from mdata.state,
the same source of truth the market data router uses.
"""

import json
import logging

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException, Query

from mdata.data import DataFrameF
from mdata.state import get_fetcher, validate_symbol_timeframe
from strategy.indicators import Indicators
from strategy.schemas import (
    IndicatorsResponse,
    LatestAllResponse,
    LatestIndicatorResponse,
    SignalCheck,
    SignalLatest,
)
from strategy.strat import Strat1

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/indicators", tags=["Indicators"])


# --------------------------------------------------
# HELPERS
# --------------------------------------------------

def _enriched(fetcher: DataFrameF, symbol: str, timeframe: str) -> pd.DataFrame:
    validate_symbol_timeframe(symbol, timeframe)
    raw = fetcher.get_dataframe(symbol, timeframe)
    try:
        out = Indicators(raw).add_indicators()
    except ValueError as e:  # not enough history yet
        logger.warning("Indicators failed [%s][%s]: %s", symbol, timeframe, e)
        raise HTTPException(status_code=503, detail=str(e))
    if out.empty:
        raise HTTPException(status_code=503, detail="No closed candles yet")
    return out


def _with_signals(fetcher: DataFrameF, symbol: str, timeframe: str) -> pd.DataFrame:
    """Indicators + Strat1 signal/position columns."""
    validate_symbol_timeframe(symbol, timeframe)
    if timeframe != Strat1.TIMEFRAME:
        raise HTTPException(
            status_code=400,
            detail=f"Strategy signals are only available on {Strat1.TIMEFRAME}",
        )
    raw = fetcher.get_dataframe(symbol, timeframe)
    try:
        out = Strat1(raw).generate()  # Strat1 computes the indicators itself
    except ValueError as e:  # not enough history yet
        logger.warning("Signals failed [%s][%s]: %s", symbol, timeframe, e)
        raise HTTPException(status_code=503, detail=str(e))
    if out.empty:
        raise HTTPException(status_code=503, detail="No closed candles yet")
    return out


def _records(df: pd.DataFrame) -> list[dict]:
    """DataFrame -> JSON-safe records (NaN/inf -> null, timestamps -> ISO)."""
    if "timestamp" not in df.columns:  # timestamp may be the index
        df = df.reset_index()
    return json.loads(df.to_json(orient="records", date_format="iso"))


# --------------------------------------------------
# INDICATOR ROUTES
# --------------------------------------------------

@router.get("", response_model=IndicatorsResponse)
async def get_indicators(
    symbol: str,
    timeframe: str,
    limit: int | None = Query(default=None, ge=1),
    fetcher: DataFrameF = Depends(get_fetcher),
):
    df = _enriched(fetcher, symbol, timeframe)
    if limit is not None:
        df = df.tail(limit)
    rows = _records(df)
    return IndicatorsResponse(
        symbol=symbol,
        timeframe=timeframe,
        count=len(rows),
        columns=list(rows[0].keys()) if rows else [],
        rows=rows,
    )


@router.get("/latest", response_model=LatestIndicatorResponse)
async def get_latest(
    symbol: str,
    timeframe: str,
    fetcher: DataFrameF = Depends(get_fetcher),
):
    df = _enriched(fetcher, symbol, timeframe)
    return LatestIndicatorResponse(
        symbol=symbol, timeframe=timeframe, row=_records(df.tail(1))[0]
    )


@router.get("/latest/all", response_model=LatestAllResponse)
async def get_latest_all(fetcher: DataFrameF = Depends(get_fetcher)):
    snapshots = []
    for symbol in fetcher.symbols:
        for tf in fetcher.timeframes[symbol]:
            try:
                row = _records(_enriched(fetcher, symbol, tf).tail(1))[0]
            except HTTPException:
                row = None  # not enough history for this pair yet
            snapshots.append(
                LatestIndicatorResponse(symbol=symbol, timeframe=tf, row=row)
            )
    return LatestAllResponse(snapshots=snapshots)


# --------------------------------------------------
# SIGNAL ROUTES
# --------------------------------------------------

@router.get("/signals", response_model=SignalCheck)
async def get_signals(
    symbol: str,
    timeframe: str,
    limit: int | None = Query(default=None, ge=1),
    signals_only: bool = Query(
        default=False, description="Only return candles where signal != 0"
    ),
    fetcher: DataFrameF = Depends(get_fetcher),
):
    df = _with_signals(fetcher, symbol, timeframe)
    if signals_only:
        df = df[df["signal"] != 0]
    if limit is not None:
        df = df.tail(limit)
    rows = _records(df)
    return SignalCheck(
        symbol=symbol,
        timeframe=timeframe,
        count=len(rows),
        columns=list(rows[0].keys()) if rows else list(df.columns),
        rows=rows,
    )


@router.get("/signals/latest", response_model=SignalLatest)
async def get_latest_signal(
    symbol: str,
    timeframe: str,
    fetcher: DataFrameF = Depends(get_fetcher),
):
    df = _with_signals(fetcher, symbol, timeframe)
    row = _records(df.tail(1))[0]
    return SignalLatest(
        symbol=symbol,
        timeframe=timeframe,
        signal=int(row["signal"]),
        position=int(row["position"]),
        row=row,
    )