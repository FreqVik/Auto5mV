"""
Process-wide engine instance, same pattern as mdata/state.py.
Start it AFTER mdata.state.startup() because it reuses the data module's fetcher.

No ENGINE_PORTFOLIO_ID? The app still boots. The engine stays idle, publishes a
`portfolio_required` event on the `trades` channel (the Telegram bot turns it into a
portfolio picker) and watches `auto` so it can remind you when a signal arrives with
nothing selected.
Selection: POST /trades/engine/start {"portfolio_id": ...}
"""

import asyncio
import json
import logging
import os
from datetime import datetime, timezone
from uuid import UUID

from fastapi import HTTPException
from redis.asyncio import Redis
from sqlalchemy import func, select

from config import Config
from data.db import SessionLocal
from trading.service import EngineConfig, TradeEngine
from mdata.state import get_fetcher
from portfolio.models import Portfolio
from trading.models import Trade

logger = logging.getLogger(__name__)

SIGNAL_CHANNEL = "auto"
TRADES_CHANNEL = "trades"
PROMPT_EVENT = "portfolio_required"
PROMPT_COOLDOWN_S = 300

engine: TradeEngine | None = None
_redis: Redis | None = None
_tasks: list[asyncio.Task] = []
_idle_task: asyncio.Task | None = None
_last_prompt: float = float("-inf")
_selection_lock = asyncio.Lock()


class PortfolioNotFoundError(LookupError):   # routes map LookupError -> 404
    pass


class OpenTradesError(ValueError):           # routes map ValueError -> 409
    pass


# ----------------------------------------------------------------------
# accessors
# ----------------------------------------------------------------------

def get_engine() -> TradeEngine:
    if engine is None:
        raise HTTPException(
            status_code=503,
            detail="No portfolio selected; GET /trades/engine to list them, "
                   "then POST /trades/engine/start",
        )
    return engine


def engine_status() -> dict:
    return {
        "running": engine is not None,
        "portfolio_id": engine.portfolio_id if engine else None,
    }


def _get_redis() -> Redis:
    """One shared client for the process; used by the engine and the idle watcher."""
    global _redis
    if _redis is None:
        url = getattr(Config, "REDIS_URL", None) or os.getenv(
            "REDIS_URL", "redis://localhost:6379/0"
        )
        _redis = Redis.from_url(url, decode_responses=True)
    return _redis


# ----------------------------------------------------------------------
# db helpers (sync)
# ----------------------------------------------------------------------

def list_portfolios() -> list[dict]:
    with SessionLocal() as db:
        rows = db.scalars(select(Portfolio)).all()
        return [
            {
                "id": p.id,
                "name": getattr(p, "name", None),   # adjust if your model names it differently
                "wallet_balance": float(p.wallet_balance),
            }
            for p in rows
        ]


def _portfolio_exists(portfolio_id: UUID) -> bool:
    with SessionLocal() as db:
        return db.get(Portfolio, portfolio_id) is not None


def _count_open_trades(portfolio_id: UUID) -> int:
    with SessionLocal() as db:
        return db.scalar(
            select(func.count()).select_from(Trade).where(
                Trade.portfolio_id == portfolio_id, Trade.status.is_(True)
            )
        ) or 0


# ----------------------------------------------------------------------
# "select a portfolio" prompt (the Telegram bot formats and displays it)
# ----------------------------------------------------------------------

async def request_portfolio(reason: str, force: bool = False, signal: dict | None = None) -> None:
    """Publish a portfolio_required event on `trades` (rate-limited unless forced)."""
    global _last_prompt
    now = asyncio.get_running_loop().time()
    if not force and now - _last_prompt < PROMPT_COOLDOWN_S:
        return
    _last_prompt = now
    payload = {
        "event": PROMPT_EVENT,
        "ts": datetime.now(timezone.utc).isoformat(),
        "reason": reason,
        "pair": (signal or {}).get("pair"),
        "direction": (signal or {}).get("direction"),
    }
    try:
        await _get_redis().publish(TRADES_CHANNEL, json.dumps(payload))
        logger.warning("Trade engine idle (%s): portfolio prompt published", reason)
    except Exception:
        logger.exception("Failed to publish portfolio prompt")


def _signal_summary(raw) -> dict | None:
    try:
        d = json.loads(raw)
        return {"pair": d.get("pair"), "direction": d.get("direction")} if isinstance(d, dict) else None
    except Exception:
        return None


async def _idle_watch() -> None:
    """While no engine runs: swallow signals on `auto`, and remind that nothing is selected."""
    while True:
        pubsub = _get_redis().pubsub(ignore_subscribe_messages=True)
        try:
            await pubsub.subscribe(SIGNAL_CHANNEL)
            async for msg in pubsub.listen():
                logger.warning("Signal on %s dropped: no portfolio selected", SIGNAL_CHANNEL)
                await request_portfolio(
                    "no portfolio is selected", signal=_signal_summary(msg["data"])
                )
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error("Idle watcher error: %s (reconnecting)", e)
            await asyncio.sleep(2)
        finally:
            try:
                await pubsub.aclose()
            except Exception:
                pass


def _start_idle() -> None:
    global _idle_task
    if _idle_task is None or _idle_task.done():
        _idle_task = asyncio.create_task(_idle_watch(), name="idle-watch")


async def _stop_idle() -> None:
    global _idle_task
    if _idle_task is not None:
        _idle_task.cancel()
        await asyncio.gather(_idle_task, return_exceptions=True)
        _idle_task = None


async def _enter_idle(reason: str) -> None:
    if engine is not None:
        return
    already = _idle_task is not None and not _idle_task.done()
    _start_idle()
    if not already:
        await request_portfolio(reason, force=True)


# ----------------------------------------------------------------------
# engine tasks
# ----------------------------------------------------------------------

def _on_task_done(task: asyncio.Task) -> None:
    if not task.cancelled() and task.exception() is not None:
        logger.error("Engine task %s crashed: %r", task.get_name(), task.exception())


def _start_tasks(instance: TradeEngine) -> None:
    for name, coro in (("listener", instance.listen()), ("monitor", instance.monitor())):
        task = asyncio.create_task(coro, name=name)
        task.add_done_callback(_on_task_done)
        _tasks.append(task)


async def _stop_tasks() -> None:
    for task in _tasks:
        task.cancel()
    await asyncio.gather(*_tasks, return_exceptions=True)
    _tasks.clear()


async def select_portfolio(portfolio_id: UUID) -> TradeEngine:
    """Start the engine for a portfolio, or safely switch when none of its trades are open."""
    global engine

    if not await asyncio.to_thread(_portfolio_exists, portfolio_id):
        raise PortfolioNotFoundError(f"Portfolio {portfolio_id} not found")

    async with _selection_lock:
        if engine is not None and engine.portfolio_id == portfolio_id:
            return engine

        previous = engine
        if previous is not None:
            engine = None
            await _stop_tasks()
            open_count = await asyncio.to_thread(_count_open_trades, previous.portfolio_id)
            if open_count:
                engine = previous
                _start_tasks(previous)
                raise OpenTradesError(
                    f"Cannot switch portfolios while {open_count} trade(s) are open; close them first"
                )

        selected = TradeEngine(
            EngineConfig(portfolio_id=str(portfolio_id)), get_fetcher(), _get_redis(), SessionLocal
        )
        try:
            await selected.start()
        except Exception:
            # we may have just stopped a previous engine: don't leave the app deaf
            await _enter_idle(f"the engine failed to start with portfolio {portfolio_id}")
            raise

        await _stop_idle()
        engine = selected
        _start_tasks(selected)
        logger.info("Trade engine running with portfolio %s", portfolio_id)

        pf = next(
            (p for p in await asyncio.to_thread(list_portfolios) if p["id"] == portfolio_id),
            None,
        )
        await selected._publish("engine_started", {
            "portfolio_id": portfolio_id,
            "name": pf["name"] if pf else None,
            "wallet_balance": pf["wallet_balance"] if pf else None,
        })
        return selected


start_engine = select_portfolio   # name the routes import


# ----------------------------------------------------------------------
# app lifecycle
# ----------------------------------------------------------------------

async def startup() -> None:
    """Never raises: a missing/bad portfolio must not stop the app from booting."""
    pid = os.getenv("ENGINE_PORTFOLIO_ID")
    if not pid:
        reason = "ENGINE_PORTFOLIO_ID is not set"
    else:
        try:
            await select_portfolio(UUID(pid))
            return
        except (ValueError, LookupError):
            logger.exception("Invalid ENGINE_PORTFOLIO_ID=%s", pid)
            reason = f"the configured portfolio ({pid}) is invalid or not found"
        except Exception:
            logger.exception("Trade engine failed to start with ENGINE_PORTFOLIO_ID=%s", pid)
            reason = f"the engine failed to start with portfolio {pid}"
    await _enter_idle(reason)


async def shutdown() -> None:
    global engine, _redis
    engine = None
    await _stop_tasks()
    await _stop_idle()
    if _redis is not None:
        await _redis.aclose()
        _redis = None
    logger.info("Trade engine stopped")