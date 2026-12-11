"""
Telegram bot for the trading app.

Embedded in the web server (see the FastAPI lifespan in the root main.py),
or standalone for local use:

    python -m tgbot.main
"""

import asyncio
import logging

from telegram import BotCommand, Update
from telegram.error import TelegramError
from telegram.ext import Application, CallbackQueryHandler, CommandHandler

from tgbot import handlers
from tgbot.api import Api, ApiError
from tgbot.config import BotConfig
from tgbot.handlers import send_portfolio_picker
from tgbot.listener import listen_trades

logger = logging.getLogger("tgbot")


async def _announce(app: Application) -> None:
    """Wait for the web server to accept requests, then send the portfolio picker."""
    cfg: BotConfig = app.bot_data["cfg"]
    api: Api = app.bot_data["api"]
    for _ in range(60):
        try:
            await api.portfolios()
            break
        except ApiError:
            await asyncio.sleep(1)
    for chat_id in cfg.allowed_ids:
        try:
            await send_portfolio_picker(app, chat_id)
        except TelegramError:
            logger.exception("Could not send startup portfolio prompt to %s", chat_id)


async def post_init(app: Application) -> None:
    cfg: BotConfig = app.bot_data["cfg"]
    app.bot_data["api"] = Api(cfg.api_base_url)

    await app.bot.set_my_commands([
        BotCommand("menu", "Show the control menu"),
        BotCommand("open", "Open trades with live PnL"),
        BotCommand("stats", "Win rate, PnL, R"),
        BotCommand("wallet", "Wallet balance"),
        BotCommand("recent", "Last closed trades"),
        BotCommand("setbalance", "Set wallet balance, e.g. /setbalance 1000"),
        BotCommand("id", "Show your Telegram id"),
    ])

    if cfg.allowed_ids:
        app.bot_data["announce"] = asyncio.create_task(_announce(app), name="tg-announce")
        app.bot_data["listener"] = asyncio.create_task(listen_trades(app), name="trades-listener")
    else:
        logger.warning(
            "TELEGRAM_ALLOWED_IDS is empty: setup mode. Send /id to the bot, put the number "
            "in TELEGRAM_ALLOWED_IDS and restart. No notifications will be sent until then."
        )


async def post_shutdown(app: Application) -> None:
    tasks = [t for t in (app.bot_data.get("announce"), app.bot_data.get("listener")) if t]
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    api = app.bot_data.get("api")
    if api:
        await api.aclose()


async def on_error(update, ctx) -> None:
    logger.error("Unhandled error", exc_info=ctx.error)


def build_app(cfg: BotConfig) -> Application:
    app = (
        Application.builder()
        .token(cfg.token)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.bot_data["cfg"] = cfg

    app.add_handler(CommandHandler(["start", "menu"], handlers.cmd_menu))
    app.add_handler(CommandHandler("open", handlers.cmd_open))
    app.add_handler(CommandHandler("stats", handlers.cmd_stats))
    app.add_handler(CommandHandler("wallet", handlers.cmd_wallet))
    app.add_handler(CommandHandler("recent", handlers.cmd_recent))
    app.add_handler(CommandHandler("setbalance", handlers.cmd_setbalance))
    app.add_handler(CommandHandler("id", handlers.cmd_id))
    app.add_handler(CallbackQueryHandler(handlers.on_button))
    app.add_error_handler(on_error)
    return app


async def start_bot() -> Application:
    """Start the bot inside an already-running event loop (no run_polling)."""
    app = build_app(BotConfig.from_env())
    await app.initialize()
    await post_init(app)        # hooks only run automatically under run_polling()
    await app.start()
    await app.updater.start_polling(allowed_updates=Update.ALL_TYPES)
    return app


async def stop_bot(app: Application) -> None:
    await app.updater.stop()
    await app.stop()
    await app.shutdown()
    await post_shutdown(app)


def main() -> None:
    """Standalone mode: the bot runs as its own process."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    # httpx logs every request URL at INFO, and Telegram's URLs contain the bot token
    logging.getLogger("httpx").setLevel(logging.WARNING)

    build_app(BotConfig.from_env()).run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
