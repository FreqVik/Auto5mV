import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI

from mdata import state
from trading import state as engine_state
from config import Config
from data.db import init_db

import portfolio.models
import trading.models  # must be imported before init_db() so the trades table is created

from mdata.routers import router
from portfolio.routers import router as portfolio_router
from strategy.routers import router as ind_router
from trading.routers import router as trades_router

from tgbot.main import start_bot, stop_bot

logging.basicConfig(level=logging.INFO)
# httpx logs every request URL at INFO, and Telegram's URLs contain the bot token
logging.getLogger("httpx").setLevel(logging.WARNING)

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    await state.startup()          # data module first, the engine reuses its fetcher
    await engine_state.startup()

    bot_app = None
    if os.getenv("TELEGRAM_BOT_TOKEN"):
        try:
            bot_app = await start_bot()
        except Exception:
            logger.exception("Telegram bot failed to start; web server continues without it")

    yield

    if bot_app:
        await stop_bot(bot_app)
    await engine_state.shutdown()
    await state.shutdown()


app = FastAPI(title=Config.SERVICE_NAME, lifespan=lifespan)
app.include_router(router)
app.include_router(portfolio_router)
app.include_router(ind_router)
app.include_router(trades_router)
