import asyncio
import json
import logging

from redis.asyncio import Redis
from telegram.constants import ParseMode
from telegram.ext import Application

from tgbot.format import fmt_event

logger = logging.getLogger(__name__)


async def _forward(app: Application, raw: str | bytes) -> None:
    cfg = app.bot_data["cfg"]
    try:
        event = json.loads(raw)
    except ValueError:
        logger.warning("Ignoring non-JSON message on %s", cfg.trades_channel)
        return
    if event.get("event") in cfg.muted_events:
        return

    text = fmt_event(event)
    for chat_id in cfg.allowed_ids:
        try:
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