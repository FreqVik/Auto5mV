"""
Routes for the market data API.

Symbols are passed as query params, not path segments — ccxt symbols
like "BTC/USDT:USDT" contain "/" and ":" which don't survive as clean
path segments without encoding headaches.
"""

import asyncio
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import PlainTextResponse

from mdata import state
from mdata.data import DataFrameFetcherError
from mdata.schemas import (
    Candle,
    Channel,
    ConfigRequest,
    ConfigResponse,
    HealthResponse,
    LatestCandleResponse,
    OHLCVResponse,
    PriceResponse,
    PricesResponse,
    StatusResponse,
    SubscriptionRequest,
    SubscriptionResponse,
    SymbolTimeframeStatus,
)

router = APIRouter(tags=["Candlesticks"])


def _df_to_candles(df, limit: int | None) -> list[Candle]:
    if limit is not None:
        df = df.tail(limit)
    return [
        Candle(
            timestamp=row.timestamp,
            open=row.open,
            high=row.high,
            low=row.low,
            close=row.close,
            volume=row.volume,
        )
        for row in df.itertuples(index=False)
    ]


# --------------------------------------------------
# HEALTH / CONFIG / STATUS
# --------------------------------------------------

@router.get("/health", response_model=HealthResponse)
async def health():
    f = state.get_fetcher()
    reachable = True
    try:
        await asyncio.wait_for(f.exchange.fetch_time(), timeout=5)
    except Exception:
        reachable = False
    return HealthResponse(
        status="ok" if reachable else "degraded",
        exchange_reachable=reachable,
    )


@router.get("/config", response_model=ConfigResponse)
async def get_config():
    return state.get_fetcher().get_configuration()


@router.put("/config", response_model=ConfigResponse)
async def update_config(payload: ConfigRequest):
    f = state.get_fetcher()
    try:
        f.configure(symbols=payload.symbols, timeframes=payload.timeframes)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

    # Reconfiguring can introduce new symbol/timeframe pairs; make sure
    # they have data instead of sitting empty until the next loop tick.
    await f.load_initial_data()
    now = datetime.now(timezone.utc)
    for symbol in f.symbols:
        for timeframe in f.timeframes[symbol]:
            state.last_updated.setdefault((symbol, timeframe), now)

    return f.get_configuration()


@router.get("/status", response_model=StatusResponse)
async def get_status():
    f = state.get_fetcher()
    now = datetime.now(timezone.utc)
    entries = []

    for symbol in f.symbols:
        for timeframe in f.timeframes[symbol]:
            df = f.dataframes[symbol][timeframe]
            updated_at = state.last_updated.get((symbol, timeframe))
            last_candle_ts = df["timestamp"].iloc[-1] if not df.empty else None
            stale = (
                updated_at is None
                or (now - updated_at).total_seconds()
                > state.staleness_threshold_seconds(timeframe)
            )
            entries.append(
                SymbolTimeframeStatus(
                    symbol=symbol,
                    timeframe=timeframe,
                    rows=len(df),
                    last_candle_ts=last_candle_ts,
                    last_updated_at=updated_at,
                    stale=stale,
                )
            )

    return StatusResponse(
        update_loop_alive=state.is_update_loop_alive(), entries=entries
    )


# --------------------------------------------------
# DATAFRAMES
# --------------------------------------------------

@router.get("/dataframes", response_model=list[OHLCVResponse])
async def list_dataframes(limit: int | None = Query(default=None, ge=1)):
    f = state.get_fetcher()
    out = []
    for symbol in f.symbols:
        for timeframe in f.timeframes[symbol]:
            df = f.dataframes[symbol][timeframe]
            candles = _df_to_candles(df, limit)
            out.append(
                OHLCVResponse(
                    symbol=symbol,
                    timeframe=timeframe,
                    count=len(candles),
                    candles=candles,
                )
            )
    return out


@router.get("/dataframes/one", response_model=OHLCVResponse)
async def get_dataframe(
    symbol: str,
    timeframe: str,
    limit: int | None = Query(default=None, ge=1),
):
    state.validate_symbol_timeframe(symbol, timeframe)
    df = state.get_fetcher().get_dataframe(symbol, timeframe)
    candles = _df_to_candles(df, limit)
    return OHLCVResponse(
        symbol=symbol, timeframe=timeframe, count=len(candles), candles=candles
    )


@router.get("/dataframes/one/latest", response_model=LatestCandleResponse)
async def get_latest_candle(symbol: str, timeframe: str):
    state.validate_symbol_timeframe(symbol, timeframe)
    df = state.get_fetcher().get_dataframe(symbol, timeframe)
    if df.empty:
        return LatestCandleResponse(symbol=symbol, timeframe=timeframe, candle=None)
    last = df.iloc[-1]
    return LatestCandleResponse(
        symbol=symbol,
        timeframe=timeframe,
        candle=Candle(
            timestamp=last.timestamp,
            open=last.open,
            high=last.high,
            low=last.low,
            close=last.close,
            volume=last.volume,
        ),
    )


@router.get("/dataframes/one/csv", response_class=PlainTextResponse)
async def get_dataframe_csv(symbol: str, timeframe: str):
    state.validate_symbol_timeframe(symbol, timeframe)
    df = state.get_fetcher().get_dataframe(symbol, timeframe)
    return df.to_csv(index=False)


@router.post("/dataframes/one/refresh", response_model=OHLCVResponse)
async def refresh_dataframe(symbol: str, timeframe: str):
    state.validate_symbol_timeframe(symbol, timeframe)
    f = state.get_fetcher()
    try:
        df = await f.append_new(symbol, timeframe)
    except DataFrameFetcherError as e:
        raise HTTPException(status_code=503, detail=str(e))
    state.last_updated[(symbol, timeframe)] = datetime.now(timezone.utc)
    candles = _df_to_candles(df, None)
    return OHLCVResponse(
        symbol=symbol, timeframe=timeframe, count=len(candles), candles=candles
    )


# --------------------------------------------------
# PRICES
# --------------------------------------------------

@router.get("/prices", response_model=PricesResponse)
async def get_prices():
    prices = await state.get_fetcher().fetch_prices()
    return PricesResponse(prices=prices)


@router.get("/prices/one", response_model=PriceResponse)
async def get_price(symbol: str):
    f = state.get_fetcher()
    if symbol not in f.symbols:
        raise HTTPException(status_code=404, detail=f"Unknown symbol: {symbol}")
    prices = await f.fetch_prices()
    if symbol not in prices:
        raise HTTPException(status_code=503, detail=f"No price available for {symbol}")
    return PriceResponse(symbol=symbol, price=prices[symbol])


# --------------------------------------------------
# SUBSCRIPTIONS (lightweight registry, single active stream expected)
# --------------------------------------------------

@router.post("/subscriptions", response_model=SubscriptionResponse)
async def create_subscription(payload: SubscriptionRequest):
    f = state.get_fetcher()
    if payload.symbol not in f.symbols:
        raise HTTPException(status_code=404, detail=f"Unknown symbol: {payload.symbol}")

    if payload.channel == Channel.ohlcv:
        raise HTTPException(
            status_code=501,
            detail="ohlcv streaming not implemented yet; poll /dataframes/one/refresh instead",
        )

    sub_id = str(uuid.uuid4())
    state.subscriptions[sub_id] = {
        "symbol": payload.symbol,
        "channel": payload.channel,
        "timeframe": payload.timeframe,
    }
    return SubscriptionResponse(
        subscription_id=sub_id,
        symbol=payload.symbol,
        channel=payload.channel,
        timeframe=payload.timeframe,
        status="registered",
    )


@router.get("/subscriptions", response_model=list[SubscriptionResponse])
async def list_subscriptions():
    return [
        SubscriptionResponse(subscription_id=sid, status="registered", **sub)
        for sid, sub in state.subscriptions.items()
    ]


@router.delete("/subscriptions/{subscription_id}")
async def delete_subscription(subscription_id: str):
    if subscription_id not in state.subscriptions:
        raise HTTPException(status_code=404, detail="Unknown subscription")
    del state.subscriptions[subscription_id]
    return {"status": "deleted"}


# --------------------------------------------------
# WEBSOCKET STREAM
# --------------------------------------------------

@router.websocket("/ws/prices")
async def ws_prices(websocket: WebSocket, symbol: str):
    """
    Direct pass-through: one websocket connection maps to one
    stream_prices() generator. No fan-out — this assumes at most one
    consumer per symbol at a time, matching a single-trade-at-a-time
    setup. If you ever need multiple simultaneous subscribers to the
    same symbol, that's when a shared upstream broadcaster earns its
    complexity back.
    """
    f = state.get_fetcher()
    if symbol not in f.symbols:
        await websocket.close(code=4404, reason=f"Unknown symbol: {symbol}")
        return

    await websocket.accept()
    try:
        async for tick in f.stream_prices(symbol):
            await websocket.send_json(tick)
    except WebSocketDisconnect:
        pass