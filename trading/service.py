"""
Paper trade engine.

  listen()   subscribe to the signal channel, save each signal to the trades table, execute it
  monitor()  watch live prices, close trades on TP / SL, update the table + portfolio wallet
  events     every action is published to the `trades` channel

Risk model:
  risk       = 10% of the portfolio wallet balance at entry (wallet 100 -> risk 10).
               This is the loss if the stop is hit, INCLUDING fees.
  entry      = ALWAYS a market order: long fills at the ask, short at the bid (taker fee)
  SL         = Supertrend value from the signal; fills like a stop-market (taker fee)
  size       = risk / (stop distance + fees per unit)  -> usually a leveraged position
  TP         = the price where NET profit (after entry + exit fees) reaches the target,
               capped at 3.0 x risk; fills like a limit order (maker fee)
    partial    = close half the remainder at 1.0R, 1.9R, 2.8R, ...; trail SL to the prior level
  wallet     = credited with the partial's net PnL at 1R, and with the remainder's net PnL
               on TP/SL: wallet += price PnL - entry fee - exit fee
  levels     = always checked against the fill price: long needs SL < entry < TP,
               short needs TP < entry < SL. Anything else is rejected, never opened.
  open limits: at most `max_open_trades` trades at once, and at most ONE per pair.
               A signal for a pair that already has an open trade is saved but rejected.
  manual close: close_trade() / close_all() exit at market (taker fee), result = "mc"
    reset:        reset_trades() deletes this portfolio's trade rows (refused while a trade is open)
"""

import asyncio
import json
import logging
import math
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal as D
from typing import Callable
from uuid import UUID

from pydantic import ValidationError
from redis.asyncio import Redis
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from trading.models import Trade
from trading.schemas import Signal, TradeStatus
from mdata.data import DataFrameF
from portfolio.models import Portfolio

logger = logging.getLogger(__name__)

_Q8, _Q10 = D("0.00000001"), D("0.0000000001")


def q8(x: D) -> D:
    return x.quantize(_Q8)


def q10(x: D) -> D:
    return x.quantize(_Q10)


class TradeNotOpenError(Exception):
    """Raised when a manual close targets a trade that is not open. `exists` tells 404 from 409."""

    def __init__(self, message: str, exists: bool):
        super().__init__(message)
        self.exists = exists


class NoPriceError(Exception):
    """Raised when no live price is available for a market exit."""


class TradesOpenError(Exception):
    """Raised when the trades table can't be reset because a trade is still open."""


@dataclass(frozen=True)
class EngineConfig:
    portfolio_id: str
    risk_fraction: D = D("0.0025")          # risk 0.25% of the wallet per trade
    rr: D = D("2.0")                      # fallback take-profit reward:risk
    max_rr: D = D("10.0")                  # maximum take-profit reward:risk
    partial_close_pct: D = D("50")        # close 50% at 1R
    max_leverage: D = D("20")             # reject trades whose size needs more than this
    max_open_trades: int = 3              # three trades at a time
    taker_fee: D = D("0.0005")            # Kraken Futures, base tier (<$5M 30d volume): 0.05%
    maker_fee: D = D("0.0002")            # Kraken Futures, base tier: 0.02%
    max_entry_deviation: D = D("0.01")    # reject if live price drifted >1% from the signal price
    signal_channel: str = "auto"
    trades_channel: str = "trades"
    price_max_age_s: int = 15


@dataclass(slots=True)
class OpenTrade:
    """In-memory copy of an open trade so the per-tick check never touches the DB."""

    id: UUID
    pair: str
    direction: str
    entry: D
    qty: D
    sl: D
    tp: D
    notional: D
    risk: D
    initial_qty: D
    risk_per_unit: D
    partial_stage: int = 0


class TradeEngine:
    def __init__(
        self,
        cfg: EngineConfig,
        fetcher: DataFrameF,
        redis: Redis,
        session_factory: Callable[[], Session],
    ):
        self.cfg = cfg
        self.fetcher = fetcher
        self.redis = redis
        self._sf = session_factory
        self._pid = UUID(cfg.portfolio_id)
        self._lock = asyncio.Lock()               # serialises signal handling and closes
        self._open: dict[str, OpenTrade] = {}     # pair -> open trade (one per pair, max_open_trades total)
        self.prices: dict[str, tuple[float, float]] = {}  # pair -> (price, local timestamp)

    @property
    def portfolio_id(self) -> UUID:
        return self._pid

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Resume monitoring any trades that were open before a restart."""
        self._open = await asyncio.to_thread(self._db_load_open)
        logger.info("Engine ready | open trades: %s", list(self._open))

    # ------------------------------------------------------------------
    # 1. subscribe to signals
    # ------------------------------------------------------------------

    async def listen(self) -> None:
        while True:
            pubsub = self.redis.pubsub(ignore_subscribe_messages=True)
            try:
                await pubsub.subscribe(self.cfg.signal_channel)
                logger.info("Subscribed to %s", self.cfg.signal_channel)
                async for msg in pubsub.listen():
                    await self._on_message(msg["data"])
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("Signal listener error: %s (reconnecting)", e)
                await asyncio.sleep(2)
            finally:
                try:
                    await pubsub.aclose()
                except Exception:
                    pass

    async def _on_message(self, raw: str | bytes) -> None:
        try:
            sig = Signal.model_validate_json(raw)
        except ValidationError as e:
            logger.error("Ignoring malformed signal: %s", e)
            return
        try:
            await self.handle_signal(sig)
        except Exception:
            logger.exception("Failed handling signal %s", sig.signal_id)

    # ------------------------------------------------------------------
    # 2 + 3. save the signal, then execute it
    # ------------------------------------------------------------------

    async def handle_signal(self, sig: Signal) -> None:
        async with self._lock:
            trade_id = await asyncio.to_thread(self._db_insert_signal, sig)
            if trade_id is None:
                logger.info("Duplicate signal ignored: %s", sig.signal_id)
                return
            await self._publish("signal_received", {
                "trade_id": trade_id, "signal_id": sig.signal_id,
                "pair": sig.pair, "direction": sig.direction, "entry": sig.entry_price,
            })
            await self._execute(trade_id, sig)

    async def _reject(self, trade_id: UUID, sig: Signal, note: str) -> None:
        await asyncio.to_thread(self._db_note, trade_id, note)
        logger.info("Signal %s rejected: %s", sig.signal_id, note)
        await self._publish("signal_rejected", {
            "trade_id": trade_id, "pair": sig.pair, "direction": sig.direction, "reason": note,
        })

    async def _execute(self, trade_id: UUID, sig: Signal) -> None:
        cfg = self.cfg
        raw_sl = sig.stop_loss if sig.stop_loss is not None else sig.indicator_values.get("SUPERT")
        if raw_sl is None:
            return await self._reject(trade_id, sig, "no stop loss (SUPERT) in signal")
        if sig.pair not in self.fetcher.symbols:
            return await self._reject(trade_id, sig, "pair is not configured in the data module")

        # One open trade per pair. self._open is keyed by pair, so without this check a
        # second signal would overwrite the first trade in memory and leave it open in the
        # DB but never monitored (no TP/SL, wallet never updated).
        if sig.pair in self._open:
            cur = self._open[sig.pair]
            return await self._reject(
                trade_id, sig,
                f"a {cur.direction} trade on {sig.pair} is already open",
            )

        existing = await asyncio.to_thread(self._db_open_pair, sig.pair)
        if existing is not None:
            return await self._reject(
                trade_id, sig,
                f"a {existing.direction} trade on {sig.pair} is already open "
                f"in portfolio {existing.portfolio_id}",
            )

        if len(self._open) >= cfg.max_open_trades:
            return await self._reject(
                trade_id, sig,
                f"max open trades reached ({len(self._open)}/{cfg.max_open_trades}: "
                f"{', '.join(self._open)})",
            )

        # Entry is ALWAYS a market order: crosses the spread (long buys the ask,
        # short sells the bid) at the current price, and pays the taker fee.
        price = await self._market_price(sig.pair, buy=sig.direction == "long")
        if price is None:
            return await self._reject(trade_id, sig, "no live price available for market entry")
        if sig.entry_price:
            drift = abs(price - D(str(sig.entry_price))) / D(str(sig.entry_price))
            if drift > cfg.max_entry_deviation:
                return await self._reject(trade_id, sig, f"price moved {drift:.2%} since the signal")

        sl = D(str(raw_sl))
        long = sig.direction == "long"
        if (long and sl >= price) or (not long and sl <= price):
            return await self._reject(trade_id, sig, f"stop {sl} is on the wrong side of entry {price}")

        # Loss per unit if the stop hits: price distance + entry fee + stop-exit fee (both taker).
        fee_t, fee_m = cfg.taker_fee, cfg.maker_fee
        risk_per_unit = abs(price - sl) + fee_t * (price + sl)

        # The strategy TP is used when supplied, but it can never exceed 3R.
        # The 2R formula is retained as the fallback for legacy signals.
        if sig.take_profit is not None:
            tp = D(str(sig.take_profit))
        elif long:
            tp = (price * (1 + fee_t) + cfg.rr * risk_per_unit) / (1 - fee_m)
        else:
            tp = (price * (1 - fee_t) - cfg.rr * risk_per_unit) / (1 + fee_m)

        max_tp = self._rr_price(price, risk_per_unit, cfg.max_rr, long)
        if long:
            tp = min(tp, max_tp)
        else:
            tp = max(tp, max_tp)
        # Final direction check on the fill price: long needs SL < entry < TP,
        # short needs TP < entry < SL. The 3R clamp above only limits how FAR the TP is;
        # it does not stop a strategy TP from sitting on the wrong side of entry.
        bad = self._check_levels(long, price, sl, tp)
        if bad:
            return await self._reject(trade_id, sig, bad)

        res = await asyncio.to_thread(
            self._db_open, trade_id, sig.pair, sig.direction, price, sl, tp, risk_per_unit
        )
        if isinstance(res, str):
            return await self._reject(trade_id, sig, res)

        self._open[res.pair] = res
        logger.info(
            "OPEN %s %s qty=%s notional=%s risk=%s entry=%s sl=%s tp=%s",
            res.direction, res.pair, res.qty, res.notional, res.risk, res.entry, res.sl, res.tp,
        )
        await self._publish("trade_opened", {
            "trade_id": res.id, "pair": res.pair, "direction": res.direction,
            "entry": res.entry, "qty": res.qty, "notional": res.notional,
            "risk_amount": res.risk, "stop_loss": res.sl, "take_profit": res.tp,
            "planned_rr": cfg.rr, "order_type": "market",
        })

    # ------------------------------------------------------------------
    # 4 + 5. monitor open trades; close on TP / SL
    # ------------------------------------------------------------------

    async def monitor(self) -> None:
        await asyncio.gather(*(self._watch(s) for s in self.fetcher.symbols))

    async def _watch(self, symbol: str) -> None:
        backoff = 1
        while True:
            try:
                async for tick in self.fetcher.stream_prices(symbol):
                    price = tick.get("price")
                    if price is None:
                        continue
                    self.prices[symbol] = (float(price), time.time())
                    backoff = 1
                    await self._check(symbol, D(str(price)))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error("[%s] price stream error: %s (retry in %ss)", symbol, e, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    async def _check(self, symbol: str, price: D) -> None:
        t = self._open.get(symbol)  # memory only; the DB is touched only on a hit
        if t is None:
            return

        long = t.direction == "long"
        max_stages = (
            int((self.cfg.max_rr - D("1")) / D("0.9")) + 1
            if self.cfg.max_rr >= D("1") else 0
        )
        while t.partial_stage < max_stages:
            target_rr = D("1") + D("0.9") * t.partial_stage
            partial_price = self._rr_price(t.entry, t.risk_per_unit, target_rr, long)
            target_precedes_tp = t.tp > partial_price if long else t.tp < partial_price
            hit_partial = price >= partial_price if long else price <= partial_price
            if not target_precedes_tp or not hit_partial:
                break
            if not await self._take_partial(t, partial_price, target_rr):
                break
            if self._open.get(symbol) is not t:
                return

        if long:
            hit_sl, hit_tp = price <= t.sl, price >= t.tp
        else:
            hit_sl, hit_tp = price >= t.sl, price <= t.tp

        if hit_sl:
            # stop-market: fills at the tick that crossed the stop (can be worse than the stop)
            await self._close(t, "sl", price, self.cfg.taker_fee)
        elif hit_tp:
            # limit order: fills at the TP price
            await self._close(t, "tp", t.tp, self.cfg.maker_fee)

    async def _close(self, t: OpenTrade, result: str, exit_price: D, fee_rate: D) -> None:
        async with self._lock:
            if self._open.get(t.pair) is not t:
                return  # already closed
            summary = await asyncio.to_thread(self._db_close, t.id, result, exit_price, fee_rate)
            self._open.pop(t.pair, None)
        if summary is None:
            return
        logger.info(
            "CLOSE %s %s %s net_pnl=%s r=%s wallet=%s",
            t.direction, t.pair, result.upper(), summary["pnl"], summary["r_multiple"], summary["wallet_balance"],
        )
        await self._publish("trade_closed", {
            "trade_id": t.id, "pair": t.pair, "direction": t.direction, "result": result,
            "entry": t.entry, "exit_price": exit_price, **summary,
        })

    async def _take_partial(self, t: OpenTrade, exit_price: D, target_rr: D) -> bool:
        stage = t.partial_stage
        pct = self.cfg.partial_close_pct
        partial_qty = self._qty(t.pair, t.qty * pct / D("100"))
        remaining_qty = t.qty - partial_qty
        min_qty = self._min_qty(t.pair)
        if partial_qty <= 0:
            return False
        if remaining_qty <= 0 or (min_qty > 0 and remaining_qty < min_qty):
            await self._close(t, "tp", exit_price, self.cfg.maker_fee)
            return False

        previous_rr = D("0") if stage == 0 else target_rr - D("0.9")
        new_stop = (
            t.entry if previous_rr == 0
            else self._rr_price(t.entry, t.risk_per_unit, previous_rr, t.direction == "long")
        )

        async with self._lock:
            if self._open.get(t.pair) is not t or t.partial_stage != stage:
                return False
            summary = await asyncio.to_thread(
                self._db_partial, t.id, partial_qty, exit_price, new_stop
            )
            if summary is None:
                return False
            t.qty = summary["remaining_qty"]
            t.sl = summary["stop_loss"]
            t.notional = q8(t.qty * t.entry)
            t.partial_stage += 1

        logger.info(
            "PARTIAL %s %s stage=%s qty=%s pnl=%s remaining_qty=%s stop=%s",
            t.direction, t.pair, t.partial_stage, summary["partial_qty"],
            summary["pnl"], t.qty, t.sl,
        )
        await self._publish("partial_taken", {
            "trade_id": t.id, "pair": t.pair, "direction": t.direction,
            "exit_price": exit_price, "partial_qty": summary["partial_qty"],
            "remaining_qty": t.qty, "stop_loss": t.sl, "stage": t.partial_stage,
            "pnl": summary["pnl"],
            "r_multiple": summary["r_multiple"],
        })
        return True

    # ------------------------------------------------------------------
    # manual close
    # ------------------------------------------------------------------

    async def close_trade(self, trade_id: UUID) -> dict:
        """Manually close an open trade with a market order (taker fee). result = "mc"."""
        async with self._lock:
            t = next((x for x in self._open.values() if x.id == trade_id), None)
            if t is None:
                exists = await asyncio.to_thread(self._db_exists, trade_id)
                raise TradeNotOpenError(
                    f"Trade {trade_id} is not open" if exists else f"Trade {trade_id} not found",
                    exists,
                )
            # long exits by selling (bid), short exits by buying (ask)
            price = await self._market_price(t.pair, buy=t.direction == "short")
            if price is None:
                raise NoPriceError(f"no live price available to close {t.pair}")
            summary = await asyncio.to_thread(
                self._db_close, t.id, "mc", price, self.cfg.taker_fee
            )
            self._open.pop(t.pair, None)
        if summary is None:
            return {}
        logger.info(
            "CLOSE %s %s MANUAL net_pnl=%s r=%s wallet=%s",
            t.direction, t.pair, summary["pnl"], summary["r_multiple"], summary["wallet_balance"],
        )
        await self._publish("trade_closed", {
            "trade_id": t.id, "pair": t.pair, "direction": t.direction, "result": "mc",
            "entry": t.entry, "exit_price": price, **summary,
        })
        return summary

    async def close_all(self) -> dict:
        """Manually close every open trade. Returns {"closed": [trade ids], "failed": [...]}."""
        closed: list[UUID] = []
        failed: list[dict[str, str]] = []
        for t in list(self._open.values()):
            try:
                await self.close_trade(t.id)
                closed.append(t.id)
            except TradeNotOpenError:
                continue  # hit TP/SL in the meantime
            except Exception as e:
                logger.exception("Manual close failed for %s", t.pair)
                failed.append({"trade_id": str(t.id), "pair": t.pair, "error": str(e)})
        return {"closed": closed, "failed": failed}

    # ------------------------------------------------------------------
    # reset the trades table
    # ------------------------------------------------------------------

    async def reset_trades(self) -> int:
        """
        Delete this portfolio's trade rows (history, rejected signals, everything).
        Refused while a trade is open: deleting it would leave the engine monitoring a
        trade that no longer exists. The wallet is not touched. Returns the rows deleted.
        """
        async with self._lock:  # no signal can be saved or executed while we delete
            if self._open:
                raise TradesOpenError(
                    f"a trade is still open ({', '.join(self._open)}); close it first"
                )
            deleted = await asyncio.to_thread(self._db_delete_all)
        logger.info("Trades table reset: %s row(s) deleted", deleted)
        await self._publish("trades_reset", {"deleted": deleted})
        return deleted

    # ------------------------------------------------------------------
    # 6. publish actions to the `trades` channel
    # ------------------------------------------------------------------

    async def _publish(self, event: str, data: dict) -> None:
        payload = {"event": event, "ts": datetime.now(timezone.utc).isoformat(), **data}
        try:
            await self.redis.publish(
                self.cfg.trades_channel,
                json.dumps(payload, default=lambda o: float(o) if isinstance(o, D) else str(o)),
            )
        except Exception:
            # a broken channel must never block trade handling
            logger.exception("Failed to publish %s", event)

    # ------------------------------------------------------------------
    # live metrics for the API
    # ------------------------------------------------------------------

    async def _quote(self, pair: str) -> dict | None:
        """Fresh last + mark price for a pair; falls back to the streamed price."""
        tk: dict = {}
        try:
            tk = await self.fetcher.exchange.fetch_ticker(pair) or {}
        except Exception:
            logger.warning("[%s] fetch_ticker failed for live metrics; using streamed price", pair)
        cached = self.prices.get(pair)
        last = tk.get("last") or (cached[0] if cached else None)
        if last is None:
            return None
        mark = tk.get("markPrice") or (tk.get("info") or {}).get("markPrice")
        return {"last": float(last), "mark": float(mark) if mark else None}

    async def enrich(self, trades: list[Trade]) -> list[TradeStatus]:
        """
        Trades -> API objects. For OPEN trades a fresh price is fetched, and `pnl` carries the
        estimated net PnL if the trade were closed now. For closed trades `pnl` is the final one.
        """
        pairs = sorted({t.pair for t in trades if t.status})
        quotes = dict(zip(pairs, await asyncio.gather(*(self._quote(p) for p in pairs))))
        out: list[TradeStatus] = []
        for t in trades:
            live = self.live_metrics(t, quotes.get(t.pair) if t.status else None)
            if t.status and live["unrealized_pnl"] is not None:
                live["pnl"] = live["unrealized_pnl"]
            out.append(TradeStatus.model_validate(t).model_copy(update=live))
        return out

    def live_metrics(self, t: Trade, quote: dict | None = None) -> dict:
        out = {
            "risk_amount": None, "current_price": None, "mark_price": None,
            "unrealized_pnl": None, "current_r": None,
            "dist_to_sl_pct": None, "dist_to_tp_pct": None,
        }
        if t.qty is None or t.entry is None or t.stop_loss is None:
            return out  # signal was rejected before execution

        entry, qty, sl = float(t.entry), float(t.qty), float(t.stop_loss)
        entry_fee = float(t.entry_fee or 0)
        risk = qty * abs(entry - sl) + entry_fee + qty * sl * float(self.cfg.taker_fee)
        out["risk_amount"] = round(risk, 8)

        if not t.status or quote is None:
            return out
        price, tp = quote["last"], float(t.take_profit)
        gross = (price - entry) * qty if t.direction == "long" else (entry - price) * qty
        # net of the entry fee and the (taker) fee it would cost to close right now
        unrealized = gross - entry_fee - qty * price * float(self.cfg.taker_fee)
        out.update(
            current_price=price,
            mark_price=quote.get("mark"),
            unrealized_pnl=round(unrealized, 8),
            current_r=round(unrealized / risk, 4) if risk else None,
            dist_to_sl_pct=round(abs(price - sl) / price * 100, 4),
            dist_to_tp_pct=round(abs(tp - price) / price * 100, 4),
        )
        return out

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    def _rr_price(self, entry: D, risk_per_unit: D, rr: D, long: bool) -> D:
        if long:
            return (entry * (D("1") + self.cfg.taker_fee) + rr * risk_per_unit) / (D("1") - self.cfg.maker_fee)
        return (entry * (D("1") - self.cfg.taker_fee) - rr * risk_per_unit) / (D("1") + self.cfg.maker_fee)

    def _risk_amount(self, entry: D, qty: D, sl: D, entry_fee: D) -> D:
        """Loss if the stop hits, fees included. Same formula the position was sized with."""
        return qty * abs(entry - sl) + entry_fee + qty * sl * self.cfg.taker_fee

    @staticmethod
    def _check_levels(long: bool, entry: D, sl: D, tp: D) -> str | None:
        """
        Returns a reject reason if the levels are on the wrong side of entry, else None.
          long : SL < entry < TP
          short: TP < entry < SL
        Both must also be positive.
        """
        if sl <= 0:
            return f"stop {sl} must be > 0"
        if tp <= 0:
            return f"take profit {tp} must be > 0"
        if long:
            if sl >= entry:
                return f"long: stop {sl} must be below entry {entry}"
            if tp <= entry:
                return f"long: take profit {tp} must be above entry {entry}"
        else:
            if sl <= entry:
                return f"short: stop {sl} must be above entry {entry}"
            if tp >= entry:
                return f"short: take profit {tp} must be below entry {entry}"
        return None

    async def _price(self, pair: str) -> D | None:
        cached = self.prices.get(pair)
        if cached and time.time() - cached[1] < self.cfg.price_max_age_s:
            return D(str(cached[0]))
        try:
            fresh = (await self.fetcher.fetch_prices()).get(pair)
        except Exception:
            logger.exception("fetch_prices failed")
            return None
        return D(str(fresh)) if fresh else None

    async def _market_price(self, pair: str, buy: bool) -> D | None:
        """
        Simulated market-order fill price: a fresh ticker is fetched at the moment of
        the order (not the cached stream price) and the order crosses the spread:
        buy -> ask, sell -> bid. Falls back to the last price if the ticker has no
        bid/ask, and to the streamed price if the REST call fails.

        Entry: long buys, short sells.  Manual exit: long sells, short buys.
        """
        try:
            t = await self.fetcher.exchange.fetch_ticker(pair)
            side_price = t.get("ask") if buy else t.get("bid")
            px = side_price or t.get("last")
            if px:
                return D(str(px))
        except Exception:
            logger.exception("[%s] fetch_ticker failed for market order", pair)
        return await self._price(pair)

    def _qty(self, pair: str, raw: D) -> D:
        try:
            return D(str(self.fetcher.exchange.amount_to_precision(pair, float(raw))))
        except Exception:
            return raw.quantize(D("0.000001"), rounding=ROUND_DOWN)

    def _min_qty(self, pair: str) -> D:
        try:
            m = self.fetcher.exchange.market(pair)["limits"]["amount"]["min"]
            return D(str(m)) if m else D(0)
        except Exception:
            return D(0)

    # ------------------------------------------------------------------
    # sync DB helpers (run in worker threads)
    # ------------------------------------------------------------------

    def _db_insert_signal(self, sig: Signal) -> UUID | None:
        px = D(str(sig.entry_price)) if sig.entry_price is not None else None
        trade = Trade(
            id=uuid.uuid4(), portfolio_id=self._pid, signal_id=sig.signal_id,
            pair=sig.pair, direction=sig.direction, entry=px, signal_price=px,
            status=False, planned_rr=self.cfg.rr,
        )
        with self._sf() as db:
            db.add(trade)
            try:
                db.commit()
            except IntegrityError:  # unique signal_id -> already processed
                db.rollback()
                return None
            return trade.id

    def _db_delete_all(self) -> int:
        from sqlalchemy import delete, func, select

        with self._sf() as db:
            n_open = db.scalar(
                select(func.count()).select_from(Trade).where(
                    Trade.portfolio_id == self._pid, Trade.status.is_(True)
                )
            )
            if n_open:  # the database is the authority, whatever the in-memory state says
                raise TradesOpenError(f"{n_open} trade(s) still open in the database; close them first")
            result = db.execute(delete(Trade).where(Trade.portfolio_id == self._pid))
            db.commit()
            return result.rowcount or 0

    def _db_exists(self, trade_id: UUID) -> bool:
        with self._sf() as db:
            return db.get(Trade, trade_id) is not None

    def _db_open_pair(self, pair: str):
        from sqlalchemy import select

        with self._sf() as db:
            return db.execute(
                select(Trade.direction, Trade.portfolio_id).where(
                    Trade.pair == pair, Trade.status.is_(True)
                ).limit(1)
            ).first()

    def _db_note(self, trade_id: UUID, note: str) -> None:
        with self._sf() as db:
            t = db.get(Trade, trade_id)
            if t is not None:
                t.note = note
                db.commit()

    def _db_load_open(self) -> dict[str, OpenTrade]:
        from sqlalchemy import select

        with self._sf() as db:
            if db.get(Portfolio, self._pid) is None:
                raise RuntimeError(f"Portfolio {self._pid} not found (check ENGINE_PORTFOLIO_ID)")
            rows = db.scalars(
                select(Trade).where(Trade.portfolio_id == self._pid, Trade.status.is_(True))
            ).all()
            out: dict[str, OpenTrade] = {}
            for t in rows:
                if t.pair in out:
                    # The DB holds two open rows for one pair (left over from the old overwrite
                    # bug). Only one can be monitored; make the other impossible to miss.
                    logger.error(
                        "DUPLICATE open trade for %s: %s is NOT monitored (keeping %s). "
                        "Close or fix it manually.",
                        t.pair, t.id, out[t.pair].id,
                    )
                    continue
                entry, qty, sl = D(str(t.entry)), D(str(t.qty)), D(str(t.stop_loss))
                tp_loaded = D(str(t.take_profit))
                is_long = t.direction == "long"
                # After a partial the stop sits exactly at entry, which is valid.
                sl_bad = sl <= 0 or (sl >= tp_loaded if is_long else sl <= tp_loaded)
                tp_bad = tp_loaded <= entry if is_long else tp_loaded >= entry
                if sl_bad or tp_bad:
                    logger.error(
                        "Open trade %s %s %s has invalid stop/target levels: "
                        "entry=%s sl=%s tp=%s. Fix or close it manually.",
                        t.direction, t.pair, t.id, entry, sl, tp_loaded,
                    )
                closed_qty = D(str(t.partial_qty or 0))
                initial_qty = qty + closed_qty
                original_risk = D(str(t.original_risk or 0))
                risk_per_unit = (
                    original_risk / initial_qty if original_risk and initial_qty
                    else abs(entry - sl) + self.cfg.taker_fee * (entry + sl)
                )
                partial_stage = 0
                if closed_qty > 0 and qty > 0:
                    remaining_fraction = float(qty / initial_qty)
                    after_each_stage = 1.0 - float(self.cfg.partial_close_pct / D("100"))
                    if 0 < after_each_stage < 1 and 0 < remaining_fraction < 1:
                        partial_stage = max(
                            1, round(math.log(remaining_fraction, after_each_stage))
                        )
                out[t.pair] = OpenTrade(
                    id=t.id, pair=t.pair, direction=t.direction, entry=entry, qty=qty,
                    sl=sl, tp=tp_loaded, notional=D(str(t.notional)),
                    risk=original_risk or q8(initial_qty * risk_per_unit),
                    initial_qty=initial_qty, risk_per_unit=risk_per_unit,
                    partial_stage=partial_stage,
                )
            return out

    def _db_open(
        self, trade_id: UUID, pair: str, direction: str,
        price: D, sl: D, tp: D, risk_per_unit: D,
    ) -> OpenTrade | str:
        """
        Size the trade so that a stop-out loses risk_fraction of the wallet (fees included),
        and mark the row open. The wallet is NOT touched here; it is updated on partial/TP/SL.
        Returns a reject reason (str) on failure.
        """
        from sqlalchemy import func, select

        cfg = self.cfg
        with self._sf() as db:
            existing = db.scalar(
                select(Trade.id).where(
                    Trade.pair == pair, Trade.status.is_(True)
                ).limit(1)
            )
            if existing is not None:
                return f"a trade on {pair} is already open"

            pf = db.get(Portfolio, self._pid, with_for_update=True)
            wallet = D(str(pf.wallet_balance))
            if wallet <= 0:
                return "wallet balance is empty"

            qty = self._qty(pair, wallet * cfg.risk_fraction / risk_per_unit)
            if qty <= 0 or qty < self._min_qty(pair):
                return f"position size {qty} is below the exchange minimum"
            notional = q8(qty * price)

            open_notional = D(str(db.scalar(
                select(func.coalesce(func.sum(Trade.notional), 0)).where(
                    Trade.portfolio_id == self._pid, Trade.status.is_(True)
                )
            )))
            total_leverage = (open_notional + notional) / wallet
            if total_leverage > cfg.max_leverage:
                return (
                    f"needs {total_leverage:.1f}x leverage across open positions "
                    f"(max {cfg.max_leverage}x); stop is too tight for {cfg.risk_fraction:.0%} risk"
                )

            entry_fee = q8(notional * cfg.taker_fee)  # charged to the wallet on close

            # Last line of defence: re-check direction on the exact values that will be
            # stored (after rounding), so a stored trade can never have SL/TP on the wrong side.
            bad = self._check_levels(direction == "long", q10(price), q10(sl), q10(tp))
            if bad:
                return bad

            t = db.get(Trade, trade_id)
            t.entry = q10(price)
            t.qty = qty
            t.notional = notional
            t.stop_loss = q10(sl)
            t.take_profit = q10(tp)
            t.entry_fee = entry_fee
            t.original_risk = q8(qty * risk_per_unit)
            t.partial_done = False
            t.status = True
            t.opened_at = datetime.now(timezone.utc)
            db.commit()
            return OpenTrade(
                id=trade_id, pair=pair, direction=direction, entry=q10(price), qty=qty,
                sl=q10(sl), tp=q10(tp), notional=notional, risk=q8(qty * risk_per_unit),
                initial_qty=qty, risk_per_unit=risk_per_unit,
            )

    def _db_partial(
        self, trade_id: UUID, partial_qty: D, exit_price: D, new_stop: D
    ) -> dict | None:
        """Record a scale-out, trail the stop, and update wallet/remaining quantity."""
        with self._sf() as db:
            t = db.get(Trade, trade_id, with_for_update=True)
            if t is None or not t.status:
                return None

            entry = D(str(t.entry))
            qty = D(str(t.qty))
            partial_qty = min(partial_qty, qty)
            remaining_qty = qty - partial_qty
            if partial_qty <= 0 or remaining_qty <= 0:
                return None

            prior_partial_qty = D(str(t.partial_qty or 0))
            prior_partial_pnl = D(str(t.partial_pnl or 0))
            initial_qty = qty + prior_partial_qty

            gross = (
                (exit_price - entry) * partial_qty
                if t.direction == "long"
                else (entry - exit_price) * partial_qty
            )
            original_entry_fee = D(str(t.entry_fee or 0))
            allocated_entry_fee = q8(original_entry_fee * partial_qty / qty)
            exit_fee = q8(exit_price * partial_qty * self.cfg.maker_fee)
            pnl = q8(gross - allocated_entry_fee - exit_fee)

            original_risk = D(str(t.original_risk or 0))
            risk_amount = (
                original_risk * partial_qty / initial_qty if original_risk and initial_qty
                else self._risk_amount(entry, partial_qty, D(str(t.stop_loss)), allocated_entry_fee)
            )
            r_multiple = (pnl / risk_amount).quantize(D("0.0001")) if risk_amount else D(0)
            cumulative_partial_pnl = q8(prior_partial_pnl + pnl)
            cumulative_partial_qty = prior_partial_qty + partial_qty

            pf = db.get(Portfolio, t.portfolio_id, with_for_update=True)
            new_wallet = max(D(0), q8(D(str(pf.wallet_balance)) + pnl))
            pf.wallet_balance = new_wallet

            t.qty = remaining_qty
            t.notional = q8(remaining_qty * entry)
            t.entry_fee = q8(original_entry_fee - allocated_entry_fee)
            t.stop_loss = q10(new_stop)
            t.partial_done = True
            t.partial_qty = cumulative_partial_qty
            t.partial_exit_price = q10(exit_price)
            t.partial_pnl = cumulative_partial_pnl
            t.partial_r_multiple = (
                (cumulative_partial_pnl / original_risk).quantize(D("0.0001"))
                if original_risk else r_multiple
            )
            db.commit()
            return {
                "partial_qty": partial_qty,
                "remaining_qty": remaining_qty,
                "stop_loss": q10(new_stop),
                "pnl": pnl,
                "r_multiple": r_multiple,
                "wallet_balance": new_wallet,
            }

    def _db_close(self, trade_id: UUID, result: str, exit_price: D, fee_rate: D) -> dict | None:
        """Close the trade; wallet += price PnL - entry fee - exit fee, in one transaction."""
        with self._sf() as db:
            t = db.get(Trade, trade_id, with_for_update=True)
            if t is None or not t.status:
                return None

            entry, qty, sl = D(str(t.entry)), D(str(t.qty)), D(str(t.stop_loss))
            entry_fee = D(str(t.entry_fee))
            gross = (exit_price - entry) * qty if t.direction == "long" else (entry - exit_price) * qty
            exit_fee = q8(exit_price * qty * fee_rate)
            net = q8(gross - entry_fee - exit_fee)

            original_risk = D(str(t.original_risk or self._risk_amount(entry, qty, sl, entry_fee)))
            partial_pnl = D(str(t.partial_pnl or 0))
            final_net = q8(partial_pnl + net)
            r_multiple = (final_net / original_risk).quantize(D("0.0001")) if original_risk else D(0)

            pf = db.get(Portfolio, t.portfolio_id, with_for_update=True)
            new_wallet = max(D(0), q8(D(str(pf.wallet_balance)) + net))
            pf.wallet_balance = new_wallet

            t.status = False
            t.result = result
            t.exit_price = q10(exit_price)
            t.exit_fee = exit_fee
            t.pnl = final_net
            t.r_multiple = r_multiple
            t.closed_at = datetime.now(timezone.utc)
            db.commit()
            return {
                "gross_pnl": q8(gross), "entry_fee": entry_fee, "exit_fee": exit_fee,
                "pnl": net, "r_multiple": r_multiple, "wallet_balance": new_wallet,
            }
