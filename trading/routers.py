from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from data.db import get_db
from trading.models import Trade
from trading.schemas import (
    CloseAllResponse,
    ResetTradesResponse,
    TradeEngineStart,
    TradeEngineStatus,
    TradeStats,
    TradeStatus,
)
from trading.service import NoPriceError, TradeEngine, TradeNotOpenError, TradesOpenError
from trading.state import engine_status, get_engine, start_engine
from trading.state import engine_status, get_engine, list_portfolios, start_engine

router = APIRouter(prefix="/trades", tags=["trades"])


@router.get("/engine", response_model=TradeEngineStatus)
def get_trade_engine_status():
    return engine_status()


@router.post("/engine/start", response_model=TradeEngineStatus)
async def start_trade_engine(payload: TradeEngineStart):
    try:
        engine = await start_engine(payload.portfolio_id)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    return {"running": True, "portfolio_id": engine.portfolio_id}


@router.get("", response_model=list[TradeStatus])
async def list_trades(
    status: Literal["open", "closed", "all"] = "all",
    pair: str | None = None,
    limit: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db),
    engine: TradeEngine = Depends(get_engine),
):
    """Selected-portfolio signals/trades, newest first."""
    stmt = select(Trade).where(Trade.portfolio_id == engine.portfolio_id)
    stmt = stmt.order_by(Trade.created_at.desc()).limit(limit)
    if status == "open":
        stmt = stmt.where(Trade.status.is_(True))
    elif status == "closed":
        stmt = stmt.where(Trade.status.is_(False), Trade.result.is_not(None))
    if pair:
        stmt = stmt.where(Trade.pair == pair)
    return await engine.enrich(list(db.scalars(stmt).all()))


@router.get("/open", response_model=list[TradeStatus])
async def open_trades(
    db: Session = Depends(get_db),
    engine: TradeEngine = Depends(get_engine),
):
    """Open trades with a fresh current/mark price, pnl, R and distance to SL/TP."""
    rows = db.scalars(
        select(Trade).where(
            Trade.portfolio_id == engine.portfolio_id, Trade.status.is_(True)
        ).order_by(Trade.opened_at)
    ).all()
    return await engine.enrich(list(rows))


@router.get("/stats", response_model=TradeStats)
def stats(db: Session = Depends(get_db), engine: TradeEngine = Depends(get_engine)):
    closed = (
        Trade.portfolio_id == engine.portfolio_id,
        Trade.status.is_(False),
        Trade.result.is_not(None),
    )
    n, pnl, avg_r, total_r = db.execute(
        select(
            func.count(),
            func.coalesce(func.sum(Trade.pnl), 0),
            func.coalesce(func.avg(Trade.r_multiple), 0),
            func.coalesce(func.sum(Trade.r_multiple), 0),
        ).where(*closed)
    ).one()
    wins = db.scalar(select(func.count()).where(*closed, Trade.pnl > 0)) or 0
    open_n = db.scalar(
        select(func.count()).where(
            Trade.portfolio_id == engine.portfolio_id, Trade.status.is_(True)
        )
    ) or 0
    return TradeStats(
        open_trades=open_n,
        closed_trades=n,
        wins=wins,
        losses=n - wins,
        win_rate_pct=round(wins / n * 100, 2) if n else 0.0,
        total_pnl=float(pnl),
        avg_r=round(float(avg_r), 4),
        total_r=round(float(total_r), 4),
    )


@router.post("/close-all", response_model=CloseAllResponse)
async def close_all_trades(
    db: Session = Depends(get_db),
    engine: TradeEngine = Depends(get_engine),
):
    """Manually close every open trade at market (taker fee)."""
    res = await engine.close_all()
    rows = [db.get(Trade, tid) for tid in res["closed"]]
    return CloseAllResponse(closed=await engine.enrich(rows), failed=res["failed"])


@router.post("/{trade_id}/close", response_model=TradeStatus)
async def close_trade(
    trade_id: UUID,
    db: Session = Depends(get_db),
    engine: TradeEngine = Depends(get_engine),
):
    """Manually close one open trade at market (taker fee). Booked as result "mc"."""
    try:
        await engine.close_trade(trade_id)
    except TradeNotOpenError as e:
        raise HTTPException(status_code=409 if e.exists else 404, detail=str(e))
    except NoPriceError as e:
        raise HTTPException(status_code=503, detail=str(e))
    return (await engine.enrich([db.get(Trade, trade_id)]))[0]


@router.get("/{trade_id}", response_model=TradeStatus)
async def get_trade(
    trade_id: UUID,
    db: Session = Depends(get_db),
    engine: TradeEngine = Depends(get_engine),
):
    t = db.get(Trade, trade_id)
    if t is None or t.portfolio_id != engine.portfolio_id:
        raise HTTPException(status_code=404, detail=f"Trade {trade_id} not found")
    return (await engine.enrich([t]))[0]


@router.delete("", response_model=ResetTradesResponse)
async def reset_trades(
    confirm: bool = Query(False, description="Must be true. Deletes this portfolio's trade history."),
    engine: TradeEngine = Depends(get_engine),
):
    """
    Reset the selected portfolio's trades, rejected signals and stats history.
    Does not change the wallet (use POST /portfolios/{id}/reset for that).
    Returns 409 while a trade is open.
    """
    if not confirm:
        raise HTTPException(status_code=400, detail="Pass ?confirm=true to delete this portfolio's trades")
    try:
        return ResetTradesResponse(deleted=await engine.reset_trades())
    except TradesOpenError as e:
        raise HTTPException(status_code=409, detail=str(e))

@router.get("/engine", response_model=TradeEngineStatus)
def get_trade_engine_status():
    status = engine_status()
    if not status["running"]:
        status["portfolios"] = list_portfolios()
    return status

@router.get("/engine", response_model=TradeEngineStatus)
def get_trade_engine_status():
    status = engine_status()
    if not status["running"]:
        status["portfolios"] = list_portfolios()
    return status