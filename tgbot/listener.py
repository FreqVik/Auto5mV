import asyncio
import json
import logging

from redis.asyncio import Redis
from telegram.constants import ParseMode
from telegram.ext import Application

from tgbot.format import fmt_event
from tgbot.handlers import send_portfolio_picker

logger = logging.getLogger(__name__)


async def _forward(app: Application, raw: str | bytes) -> None:
    cfg = app.bot_data["cfg"]
    try:
        event = json.loads(raw)
    except ValueError:
        logger.warning("Ignoring non-JSON message on %s", cfg.trades_channel)
        return

    ev = event.get("event")
    api = app.bot_data["api"]
    # keep the bot's idea of the active portfolio in sync, even if the event is muted
    if ev == "engine_started" and event.get("portfolio_id"):
        api.select_portfolio(str(event["portfolio_id"]))
    elif ev == "portfolio_required":
        api.clear_selection()

    if ev in cfg.muted_events:
        return

    text = fmt_event(event)
    for chat_id in cfg.allowed_ids:
        try:
            if ev == "portfolio_required":
                await send_portfolio_picker(app, chat_id, intro=text)   # message + portfolio buttons
            else:
                await app.bot.send_message(chat_id, text, parse_mode=ParseMode.HTML)
        except Exception as e:  # one blocked chat must not stop the others (or the listener)
            logger.error("Failed to notify %s: %s", chat_id, e)


async def listen_trades(app: Application) -> None:
    """Subscribe to the engine's `trades` channel and push every event to Telegram."""
    cfg = app.bot_data["cfg"]
    redis = Redis.from_url(cfg.redis_url, decode_responses=True)
    try:
        while True:
            pubsub = redis.pubsub(ignore_subscribe_messages=True)
            try:
                await pubsub.subscribe(cfg.trades_channel)
                logger.info("Subscribed to Redis channel %s", cfg.trades_channel)
                async for msg in pubsub.listen():
                    await _forward(app, msg["data"])
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Trades listener error: %s (reconnecting)", e)
                await asyncio.sleep(2)
            finally:
                try:
                    await pubsub.aclose()
                except Exception:
                    pass
    finally:
        await redis.aclose()