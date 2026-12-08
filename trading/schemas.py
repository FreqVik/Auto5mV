from datetime import datetime
import json
from typing import Any, Literal
from uuid import UUID

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    computed_field,
    field_validator,
    model_validator,
)


class Signal(BaseModel):
    """Normalized signal accepted from strategy streams or legacy Pub/Sub."""

    signal_id: str
    pair: str
    direction: Literal["long", "short"]
    entry_price: float | None = Field(
        default=None, validation_alias=AliasChoices("entry_price", "signal_price")
    )
    stop_loss: float | None = None
    take_profit: float | None = None
    raw_payload: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def preserve_input_payload(cls, value):
        if isinstance(value, dict):
            raw_payload = value.get("raw_payload", value)
            normalized = dict(value)

            if normalized.get("stop_loss") is None:
                indicator_values = normalized.get("indicator_values")
                if isinstance(indicator_values, dict):
                    normalized["stop_loss"] = indicator_values.get("SUPERT")

            normalized.pop("indicator_values", None)
            return {**normalized, "raw_payload": raw_payload}
        return value

    @classmethod
    def from_strategy_packet(cls, packet: dict[str, Any], stream_id: str) -> "Signal":
        if packet.get("event") != "ENTRY":
            raise ValueError("strategy stream message is not an ENTRY event")

        setup = packet.get("setup") or {}
        trade = packet.get("trade") or {}
        order = packet.get("order") or {}
        side = setup.get("side") or order.get("action")
        direction = {"LONG": "long", "BUY": "long", "SHORT": "short", "SELL": "short"}.get(
            str(side).upper()
        )
        if direction is None:
            raise ValueError(f"unsupported strategy signal side: {side!r}")

        stop_loss = trade.get("stop")
        if stop_loss is None:
            stop_loss = order.get("stop_loss")
        entry_price = trade.get("entry")
        if entry_price is None:
            entry_price = (packet.get("candle") or {}).get("close")
        take_profit = trade.get("target")

        return cls(
            signal_id=f"strategy:{stream_id}",
            pair=packet.get("symbol"),
            direction=direction,
            entry_price=entry_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            raw_payload=packet,
        )


class TradeRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    signal_id: str
    pair: str
    direction: str
    entry: float | None
    status: bool                    # True = open
    result: str | None              # "tp" | "sl" | "mc" (manual close)
    note: str | None

    signal_price: float | None
    signal_payload: dict[str, Any] | None = None
    qty: float | None
    notional: float | None
    stop_loss: float | None
    take_profit: float | None
    planned_rr: float               # target reward:risk (2.0)

    exit_price: float | None
    entry_fee: float | None
    exit_fee: float | None
    pnl: float | None               # net of fees. Closed: final. Open: estimate if closed now
    r_multiple: float | None        # realised R (closed trades)
    partial_done: bool = False
    partial_qty: float | None = None
    partial_exit_price: float | None = None
    partial_pnl: float | None = None
    partial_r_multiple: float | None = None

    created_at: datetime
    opened_at: datetime | None
    closed_at: datetime | None

    @field_validator("signal_payload", mode="before")
    @classmethod
    def decode_signal_payload(cls, value):
        if isinstance(value, str):
            return json.loads(value)
        return value

    @computed_field
    @property
    def won(self) -> bool | None:
        return None if self.result is None or self.pnl is None else self.pnl > 0


class TradeStatus(TradeRead):
    """TradeRead plus live metrics (only populated while the trade is open)."""

    risk_amount: float | None = None      # loss if the stop hits, fees included
    current_price: float | None = None    # last traded price (what TP/SL are checked against)
    mark_price: float | None = None       # exchange mark price, when the ticker provides it
    unrealized_pnl: float | None = None   # price PnL - entry fee - est. taker fee to close now
    current_r: float | None = None        # unrealized_pnl / amount risked
    dist_to_sl_pct: float | None = None
    dist_to_tp_pct: float | None = None


class TradeStats(BaseModel):
    open_trades: int
    closed_trades: int
    wins: int
    losses: int
    win_rate_pct: float
    total_pnl: float
    avg_r: float
    total_r: float


class CloseAllResponse(BaseModel):
    closed: list[TradeStatus]
    failed: list[dict[str, str]]


class ResetTradesResponse(BaseModel):
    deleted: int


class TradeEngineStart(BaseModel):
    portfolio_id: UUID


class TradeEngineStatus(BaseModel):
    running: bool
    portfolio_id: UUID | None = None

class PortfolioOption(BaseModel):
    id: UUID
    name: str | None = None
    wallet_balance: float


class TradeEngineStart(BaseModel):
    portfolio_id: UUID


class TradeEngineStatus(BaseModel):
    running: bool
    portfolio_id: UUID | None = None
    portfolios: list[PortfolioOption] | None = None   # only filled while idle