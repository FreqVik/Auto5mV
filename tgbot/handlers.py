"""
Commands and inline-button handlers.

Every entry point is wrapped in `authorized`, so only ids in TELEGRAM_ALLOWED_IDS can use the bot.
Destructive actions (close, close-all, reset, set balance) always ask for confirmation first.
"""

import functools
import logging
from decimal import Decimal, InvalidOperation

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest
from telegram.ext import ContextTypes

from tgbot.api import Api, ApiError
from tgbot.format import (
    esc,
    fmt_open_trade,
    fmt_recent,
    fmt_stats,
    fmt_wallet,
    money,
    num,
    portfolio_label,
    px,
)

logger = logging.getLogger(__name__)
Ctx = ContextTypes.DEFAULT_TYPE


# --------------------------------------------------------------------
# keyboards + reply helper
# --------------------------------------------------------------------

def btn(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text, callback_data=data)


def main_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [btn("📊 Open trades", "open"), btn("📈 Stats", "stats")],
        [btn("💼 Wallet", "wallet"), btn("🧾 Recent", "recent")],
        [btn("✋ Close all", "closeall"), btn("🔄 Reset wallet", "reset")],
        [btn("🗑 Clear history", "clear")],
    ])


def nav(refresh: str | None = None) -> InlineKeyboardMarkup:
    row = [btn("⬅ Menu", "menu")]
    if refresh:
        row.insert(0, btn("🔄 Refresh", refresh))
    return InlineKeyboardMarkup([row])


def confirm(yes_data: str, yes_label: str = "✅ Yes") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[btn(yes_label, yes_data), btn("✖ Cancel", "menu")]])


async def reply(update: Update, text: str, kb: InlineKeyboardMarkup | None = None) -> None:
    """Edit the message when triggered by a button, send a new one when triggered by a command."""
    q = update.callback_query
    try:
        if q:
            await q.edit_message_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)
        else:
            await update.effective_message.reply_text(text, parse_mode=ParseMode.HTML, reply_markup=kb)
    except BadRequest as e:
        if "not modified" not in str(e).lower():  # Refresh with identical content is fine
            raise


def authorized(fn):
    @functools.wraps(fn)
    async def wrapper(update: Update, ctx: Ctx):
        user = update.effective_user
        allowed = ctx.bot_data["cfg"].allowed_ids
        if user is None or user.id not in allowed:
            if update.callback_query:
                await update.callback_query.answer("Not authorized", show_alert=True)
            elif update.effective_message and user:
                await update.effective_message.reply_text(
                    f"Not authorized. Your Telegram id is {user.id}; "
                    "add it to TELEGRAM_ALLOWED_IDS to use this bot."
                )
            return
        try:
            api = ctx.bot_data.get("api")
            selected_id = api.selected_portfolio_id if api else None
            if selected_id is not None:
                portfolios = await api.portfolios()
                if not any(str(p["id"]) == selected_id for p in portfolios):
                    api.clear_selection()
                    if not portfolios:
                        return await reply(
                            update,
                            "Your selected portfolio no longer exists. No portfolios are available; create one first.",
                        )
                    text, kb = portfolio_picker(portfolios)
                    return await reply(
                        update,
                        "Your selected portfolio no longer exists. Choose an available portfolio:\n\n" + text,
                        kb,
                    )
            await fn(update, ctx)
        except ApiError as e:
            await reply(update, f"❌ {esc(e)}", nav())
    return wrapper


def _api(ctx: Ctx) -> Api:
    return ctx.bot_data["api"]


# --------------------------------------------------------------------
# portfolio picker
# --------------------------------------------------------------------

def portfolio_picker(portfolios: list[dict], offset: int = 0, intro: str | None = None):
    """Message text + keyboard listing portfolios by name and balance (10 per page)."""
    page_size = 10
    page = portfolios[offset:offset + page_size]
    rows = [[btn(portfolio_label(p), f"pf:{p['id']}")] for p in page]
    navigation = []
    if offset > 0:
        navigation.append(btn("⬅ Previous", f"pfpage:{max(0, offset - page_size)}"))
    if offset + page_size < len(portfolios):
        navigation.append(btn("Next ➡", f"pfpage:{offset + page_size}"))
    if navigation:
        rows.append(navigation)

    end = min(offset + page_size, len(portfolios))
    text = (intro + "\n\n" if intro else "") + (
        f"<b>Which portfolio do you want to trade with?</b> ({offset + 1}–{end} of {len(portfolios)})\n"
        "Tap one to start the engine."
    )
    return text, InlineKeyboardMarkup(rows)


async def show_portfolios(update: Update, ctx: Ctx, offset: int = 0) -> None:
    portfolios = await _api(ctx).portfolios()
    if not portfolios:
        return await reply(update, "No portfolios are available. Create one first, then choose it here.")
    text, kb = portfolio_picker(portfolios, offset)
    await reply(update, text, kb)


async def send_portfolio_picker(app, chat_id: int, intro: str | None = None) -> None:
    """Send the portfolio prompt as a new message (bot start, or engine idle)."""
    api: Api = app.bot_data["api"]
    try:
        portfolios = await api.portfolios()
    except ApiError as e:
        logger.error("Could not load portfolios for Telegram chat %s: %s", chat_id, e)
        await app.bot.send_message(chat_id, f"❌ Could not load portfolios: {esc(e)}", parse_mode=ParseMode.HTML)
        return
    if not portfolios:
        await app.bot.send_message(chat_id, "No portfolios are available. Create one first, then send /start.")
        return
    text, kb = portfolio_picker(portfolios, 0, intro)
    await app.bot.send_message(chat_id, text, parse_mode=ParseMode.HTML, reply_markup=kb)


# --------------------------------------------------------------------
# read-only views
# --------------------------------------------------------------------

async def show_menu(update: Update, ctx: Ctx) -> None:
    if _api(ctx).selected_portfolio_id is None:
        return await show_portfolios(update, ctx)
    await reply(update, "<b>Paper trading</b>\nChoose an action:", main_menu())


async def view_open(update: Update, ctx: Ctx) -> None:
    trades = await _api(ctx).open_trades()
    if not trades:
        return await reply(update, "No open trades.", nav("open"))
    rows = [[btn(f"❌ Close {t['pair']}", f"cx:{t['id']}")] for t in trades]
    rows.append([btn("🔄 Refresh", "open"), btn("⬅ Menu", "menu")])
    text = "<b>📊 Open trades</b>\n\n" + "\n\n".join(fmt_open_trade(t) for t in trades)
    await reply(update, text, InlineKeyboardMarkup(rows))


async def view_stats(update: Update, ctx: Ctx) -> None:
    api = _api(ctx)
    await reply(update, fmt_stats(await api.stats(), await api.portfolio()), nav("stats"))


async def view_wallet(update: Update, ctx: Ctx) -> None:
    await reply(update, fmt_wallet(await _api(ctx).portfolio()), nav("wallet"))


async def view_recent(update: Update, ctx: Ctx) -> None:
    await reply(update, fmt_recent(await _api(ctx).recent(10)), nav("recent"))


# --------------------------------------------------------------------
# close one / close all
# --------------------------------------------------------------------

async def ask_close(update: Update, ctx: Ctx, trade_id: str) -> None:
    t = await _api(ctx).trade(trade_id)
    if not t.get("status"):
        return await reply(update, "That trade is already closed.", nav("open"))
    await reply(
        update,
        f"Close this trade at market?\n\n{fmt_open_trade(t)}",
        confirm(f"cy:{trade_id}", "✅ Yes, close"),
    )


async def do_close(update: Update, ctx: Ctx, trade_id: str) -> None:
    t = await _api(ctx).close_trade(trade_id)
    await reply(
        update,
        f"✋ Closed {esc(t['pair'])} at <code>{px(t.get('exit_price'))}</code>\n"
        f"Net PnL: <b>{money(t.get('pnl'), True)}</b> ({num(t.get('r_multiple')):+.2f}R)",
        nav("open"),
    )


async def ask_close_all(update: Update, ctx: Ctx) -> None:
    trades = await _api(ctx).open_trades()
    if not trades:
        return await reply(update, "No open trades to close.", nav("open"))
    pairs = ", ".join(esc(t["pair"]) for t in trades)
    await reply(update, f"Close ALL open trades at market?\n{pairs}", confirm("closeall:yes", "✅ Yes, close all"))


async def do_close_all(update: Update, ctx: Ctx) -> None:
    res = await _api(ctx).close_all()
    lines = [f"✋ Closed {len(res['closed'])} trade(s)."]
    for t in res["closed"]:
        lines.append(f"{esc(t['pair'])}: <b>{money(t.get('pnl'), True)}</b> ({num(t.get('r_multiple')):+.2f}R)")
    for f in res["failed"]:
        lines.append(f"❌ {esc(f['pair'])}: {esc(f['error'])}")
    await reply(update, "\n".join(lines), nav("open"))


# --------------------------------------------------------------------
# wallet reset / set balance (refused while a trade is open)
# --------------------------------------------------------------------

_BLOCKED = (
    "A trade is open, so the wallet can't be changed right now "
    "(the engine would mix the change into that trade's result). Close it first."
)


def _blocked_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[btn("📊 Open trades", "open"), btn("⬅ Menu", "menu")]])


async def ask_reset(update: Update, ctx: Ctx) -> None:
    api = _api(ctx)
    if await api.open_trades():
        return await reply(update, _BLOCKED, _blocked_kb())
    pf = await api.portfolio()
    await reply(
        update,
        "<b>Reset wallet?</b>\n"
        f"Current: {money(pf['wallet_balance'])}\n"
        f"Reset to initial: <b>{money(pf['initial_balance'])}</b>\n"
        "<i>Trade history and stats are kept.</i>",
        confirm("reset:yes", "✅ Yes, reset"),
    )


async def do_reset(update: Update, ctx: Ctx) -> None:
    api = _api(ctx)
    if await api.open_trades():  # re-check: a trade may have opened since the confirmation
        return await reply(update, _BLOCKED, _blocked_kb())
    pf = await api.reset_wallet()
    await reply(update, f"🔄 Wallet reset to <b>{money(pf['wallet_balance'])}</b>.", nav("wallet"))


async def cmd_setbalance(update: Update, ctx: Ctx) -> None:
    try:
        amount = Decimal(ctx.args[0])
        if amount < 0 or not amount.is_finite():
            raise InvalidOperation
    except (IndexError, InvalidOperation):
        return await reply(update, "Usage: <code>/setbalance 1000</code>", nav())
    api = _api(ctx)
    if await api.open_trades():
        return await reply(update, _BLOCKED, _blocked_kb())
    pf = await api.portfolio()
    await reply(
        update,
        f"Set wallet balance to <b>{money(amount)}</b>?\n"
        f"Current: {money(pf['wallet_balance'])}\n"
        "<i>The initial balance is unchanged, so Reset still returns to it.</i>",
        confirm(f"by:{format(amount, 'f')}", "✅ Yes, set"),
    )


async def do_setbalance(update: Update, ctx: Ctx, raw: str) -> None:
    try:
        amount = Decimal(raw)
        if amount < 0 or not amount.is_finite():
            raise InvalidOperation
    except InvalidOperation:
        return await reply(update, "Invalid amount.", nav())
    api = _api(ctx)
    if await api.open_trades():
        return await reply(update, _BLOCKED, _blocked_kb())
    pf = await api.set_balance(format(amount, "f"))
    await reply(update, f"💼 Wallet set to <b>{money(pf['wallet_balance'])}</b>.", nav("wallet"))


# --------------------------------------------------------------------
# clear the trades table (refused while a trade is open)
# --------------------------------------------------------------------

_CLEAR_BLOCKED = "A trade is still open, so the history can't be cleared. Close it first."


async def ask_clear(update: Update, ctx: Ctx) -> None:
    if await _api(ctx).open_trades():
        return await reply(update, _CLEAR_BLOCKED, _blocked_kb())
    await reply(
        update,
        "<b>Clear trade history?</b>\n"
        "Deletes ALL rows in the trades table (closed trades, rejected signals) "
        "and resets /stats to zero.\n"
        "<i>The wallet is not changed.</i>",
        confirm("clear:yes", "✅ Yes, delete all"),
    )


async def do_clear(update: Update, ctx: Ctx) -> None:
    api = _api(ctx)
    if await api.open_trades():  # re-check at confirmation time
        return await reply(update, _CLEAR_BLOCKED, _blocked_kb())
    res = await api.clear_trades()
    await reply(update, f"🗑 Deleted {res['deleted']} trade row(s).", nav("stats"))


# --------------------------------------------------------------------
# entry points
# --------------------------------------------------------------------

async def cmd_id(update: Update, ctx: Ctx) -> None:
    """Open to everyone: tells you the id to put in TELEGRAM_ALLOWED_IDS."""
    user = update.effective_user
    await update.effective_message.reply_text(f"Your Telegram id: {user.id}")


_SIMPLE = {
    "menu": show_menu,
    "open": view_open,
    "stats": view_stats,
    "wallet": view_wallet,
    "recent": view_recent,
    "closeall": ask_close_all,
    "closeall:yes": do_close_all,
    "reset": ask_reset,
    "reset:yes": do_reset,
    "clear": ask_clear,
    "clear:yes": do_clear,
}


@authorized
async def on_button(update: Update, ctx: Ctx) -> None:
    q = update.callback_query
    await q.answer()  # stops the button's loading spinner
    data = q.data or ""
    if data.startswith("pfpage:"):
        return await show_portfolios(update, ctx, int(data[7:]))
    if data.startswith("pf:"):
        portfolio_id = data[3:]
        api = _api(ctx)
        portfolios = await api.portfolios()
        if not any(str(p["id"]) == portfolio_id for p in portfolios):
            api.clear_selection()
            if not portfolios:
                return await reply(update, "That portfolio no longer exists. No portfolios are available.")
            text, kb = portfolio_picker(portfolios)
            return await reply(
                update,
                "That portfolio no longer exists. Choose an available portfolio:\n\n" + text,
                kb,
            )
        await api.start_engine(portfolio_id)
        api.select_portfolio(portfolio_id)
        return await reply(
            update,
            f"<b>Trading engine started</b>\nPortfolio: <code>{esc(portfolio_id)}</code>\n\n"
            "Choose an action:",
            main_menu(),
        )
    if data in _SIMPLE:
        return await _SIMPLE[data](update, ctx)
    if data.startswith("cx:"):
        return await ask_close(update, ctx, data[3:])
    if data.startswith("cy:"):
        return await do_close(update, ctx, data[3:])
    if data.startswith("by:"):
        return await do_setbalance(update, ctx, data[3:])
    logger.warning("Unknown callback data: %r", data)


# Wrapped command handlers (registered in main.py)
cmd_menu = authorized(show_menu)
cmd_portfolio = authorized(show_portfolios)
cmd_open = authorized(view_open)
cmd_stats = authorized(view_stats)
cmd_wallet = authorized(view_wallet)
cmd_recent = authorized(view_recent)
cmd_setbalance = authorized(cmd_setbalance)