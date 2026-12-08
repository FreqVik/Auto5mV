"""Telegram (HTML) formatting for trade events and API responses."""

import html
import json
from datetime import datetime
from typing import Any

DIR_ICON = {"long": "🟢", "short": "🔴"}
RESULT = {
    "tp": ("✅", "Take profit"),
    "sl": ("🛑", "Stop loss"),
    "mc": ("✋", "Manual close"),
}


def num(x: Any, default: float = 0.0) -> float:
    """Portfolio endpoints serialise Decimals as strings, so always coerce."""
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def esc(x: Any) -> str:
    return html.escape(str(x))


def px(x: Any) -> str:
    """Price with sensible decimals for both BTC-sized and DOGE-sized numbers."""
    if x is None:
        return "n/a"
    v = num(x)
    a = abs(v)
    d = 2 if a >= 1000 else 4 if a >= 1 else 6 if a >= 0.01 else 8
    s = f"{v:,.{d}f}"
    return s.rstrip("0").rstrip(".") if "." in s else s


def money(x: Any, signed: bool = False) -> str:
    v = num(x)
    sign = "-" if v < 0 else ("+" if signed else "")
    return f"{sign}${abs(v):,.2f}"


def pnl_icon(v: float) -> str:
    return "🟢" if v > 0 else "🔴" if v < 0 else "⚪"


def short_time(iso: str | None) -> str:
    if not iso:
        return ""
    try:
        return datetime.fromisoformat(iso).strftime("%b %d %H:%M")
    except ValueError:
        return ""


def portfolio_label(p: dict) -> str:
    """Button text for a portfolio: name (or short id) and balance."""
    name = p.get("name") or f"Portfolio {str(p['id'])[:8]}"
    return f"{name} · {money(p.get('wallet_balance'))}"


# --------------------------------------------------------------------
# events published by the engine on the `trades` channel
# --------------------------------------------------------------------

def fmt_event(e: dict) -> str:
    ev = e.get("event")
    d = str(e.get("direction") or "")
    pair = esc(e.get("pair") or "")
    head = f"{DIR_ICON.get(d, '')} {esc(d.upper())} {pair}"

    if ev == "trade_opened":
        return (
            f"{DIR_ICON.get(d, '')} <b>Trade opened</b>: {esc(d.upper())} {pair}\n"
            f"Entry (market): <code>{px(e.get('entry'))}</code>\n"
            f"Size: {px(e.get('qty'))} ({money(e.get('notional'))})\n"
            f"SL <code>{px(e.get('stop_loss'))}</code> · "
            f"TP <code>{px(e.get('take_profit'))}</code> ({num(e.get('planned_rr')):g}R)\n"
            f"Risk: {money(e.get('risk_amount'))}"
        )

    if ev == "trade_closed":
        icon, label = RESULT.get(str(e.get("result")), ("🏁", str(e.get("result"))))
        pnl = num(e.get("pnl"))
        fees = num(e.get("entry_fee")) + num(e.get("exit_fee"))
        return (
            f"{icon} <b>{esc(label)}</b>: {head}\n"
            f"<code>{px(e.get('entry'))}</code> → <code>{px(e.get('exit_price'))}</code>\n"
            f"Net PnL: {pnl_icon(pnl)} <b>{money(pnl, True)}</b> "
            f"({num(e.get('r_multiple')):+.2f}R) · fees {money(fees)}\n"
            f"Wallet: <b>{money(e.get('wallet_balance'))}</b>"
        )

    if ev == "signal_rejected":
        return f"⚠️ <b>Signal rejected</b>: {head}\n{esc(e.get('reason', ''))}"

    if ev == "signal_received":
        return f"📡 <b>Signal</b>: {head} @ <code>{px(e.get('entry'))}</code>"

    if ev == "trades_reset":
        return f"🗑 <b>Trades table cleared</b>: {int(num(e.get('deleted')))} row(s) deleted"

    if ev == "portfolio_required":
        lines = ["⚠️ <b>No portfolio selected</b>"]
        if e.get("pair"):
            lines.append(f"📡 {head} signal arrived and was dropped.")
        lines.append("The trade engine is paused, so new signals are being ignored.")
        reason = str(e.get("reason") or "")
        if reason:
            lines.append(f"<i>Reason: {esc(reason[0].upper() + reason[1:])}.</i>")
        return "\n".join(lines)

    if ev == "engine_started":
        who = esc(e["name"]) if e.get("name") else f"<code>{esc(e.get('portfolio_id'))}</code>"
        bal = f" ({money(e['wallet_balance'])})" if e.get("wallet_balance") is not None else ""
        return f"✅ <b>Trade engine started</b> with {who}{bal}\nListening for signals."

    return f"ℹ️ <pre>{esc(json.dumps(e)[:1500])}</pre>"


# --------------------------------------------------------------------
# API responses
# --------------------------------------------------------------------

def fmt_open_trade(t: dict) -> str:
    d = str(t.get("direction", ""))
    pnl = t.get("unrealized_pnl")

    price = f"Entry <code>{px(t.get('entry'))}</code> → Now <code>{px(t.get('current_price'))}</code>"
    if t.get("mark_price"):
        price += f" (mark <code>{px(t['mark_price'])}</code>)"

    if pnl is not None:
        pnl_line = f"PnL: {pnl_icon(num(pnl))} <b>{money(pnl, True)}</b> ({num(t.get('current_r')):+.2f}R)"
    else:
        pnl_line = "PnL: n/a (no live price)"

    def away(key: str) -> str:
        return f" ({num(t[key]):.2f}% away)" if t.get(key) is not None else ""

    return (
        f"{DIR_ICON.get(d, '')} <b>{esc(d.upper())} {esc(t.get('pair'))}</b>\n"
        f"{price}\n"
        f"{pnl_line}\n"
        f"SL <code>{px(t.get('stop_loss'))}</code>{away('dist_to_sl_pct')} · "
        f"TP <code>{px(t.get('take_profit'))}</code>{away('dist_to_tp_pct')}\n"
        f"Size {px(t.get('qty'))} ({money(t.get('notional'))}) · Risk {money(t.get('risk_amount'))}"
    )


def fmt_recent(trades: list[dict]) -> str:
    if not trades:
        return "No closed trades yet."
    lines = []
    for t in trades:
        icon, label = RESULT.get(str(t.get("result")), ("🏁", str(t.get("result"))))
        pnl = num(t.get("pnl"))
        lines.append(
            f"{icon} {esc(t.get('pair'))} {esc(str(t.get('direction')).upper())} · "
            f"<b>{money(pnl, True)}</b> ({num(t.get('r_multiple')):+.2f}R) · "
            f"{esc(short_time(t.get('closed_at')))}"
        )
    return "<b>Recent closed trades</b>\n\n" + "\n".join(lines)


def fmt_stats(s: dict, pf: dict | None = None) -> str:
    text = (
        "<b>📈 Stats</b>\n\n"
        f"Closed: {s['closed_trades']} ({s['wins']}W / {s['losses']}L) · "
        f"win rate <b>{num(s['win_rate_pct']):.1f}%</b>\n"
        f"Total PnL: <b>{money(s['total_pnl'], True)}</b>\n"
        f"Avg R: {num(s['avg_r']):+.2f} · Total R: {num(s['total_r']):+.2f}\n"
        f"Open trades: {s['open_trades']}"
    )
    if pf:
        text += f"\nWallet: <b>{money(pf['wallet_balance'])}</b>"
    return text


def fmt_wallet(pf: dict) -> str:
    wallet, initial = num(pf["wallet_balance"]), num(pf["initial_balance"])
    change = (wallet - initial) / initial * 100 if initial else 0.0
    return (
        "<b>💼 Wallet</b>\n\n"
        f"Balance: <b>{money(wallet)}</b>\n"
        f"Initial: {money(initial)}\n"
        f"Change: {change:+.2f}% (realised, open trades not included)"
    )