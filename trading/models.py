import uuid
from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import UUID, Boolean, DateTime, ForeignKey, Numeric, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from data.db import Base


def _now() -> datetime:
    return datetime.now(timezone.utc)


class Trade(Base):
    """
    One row per signal received.

    Lifecycle:
      1. signal read      -> row inserted (status=False, entry=signal price)
      2. trade executed   -> entry becomes the simulated fill, sl/tp/qty/fees set, status=True
      3. TP or SL hit     -> status=False, result="tp"|"sl", exit/pnl/r_multiple set
      (or rejected        -> status stays False, result stays NULL, `note` says why)
    """

    __tablename__ = "trades"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    portfolio_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("portfolios.id", ondelete="CASCADE"),
        index=True,
        nullable=False,
    )
    signal_id: Mapped[str] = mapped_column(String(200), unique=True, index=True, nullable=False)

    pair: Mapped[str] = mapped_column(String(32), index=True, nullable=False)
    direction: Mapped[str] = mapped_column(String(5), nullable=False)          # long | short
    entry: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))             # fill price once executed
    status: Mapped[bool] = mapped_column(Boolean, index=True, default=False)   # True = trade open
    result: Mapped[str | None] = mapped_column(String(2))                      # "tp" | "sl" | "mc" (manual close)
    note: Mapped[str | None] = mapped_column(Text)                             # rejection reason etc.

    signal_price: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))      # candle close from the signal
    signal_payload: Mapped[str | None] = mapped_column(Text)
    qty: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))
    notional: Mapped[Decimal | None] = mapped_column(Numeric(20, 8))
    stop_loss: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))
    take_profit: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))
    planned_rr: Mapped[Decimal] = mapped_column(Numeric(6, 2), default=Decimal("2.0"))

    exit_price: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))
    entry_fee: Mapped[Decimal | None] = mapped_column(Numeric(20, 8))
    exit_fee: Mapped[Decimal | None] = mapped_column(Numeric(20, 8))
    pnl: Mapped[Decimal | None] = mapped_column(Numeric(20, 8))                # net of both fees
    r_multiple: Mapped[Decimal | None] = mapped_column(Numeric(10, 4))         # realised, net pnl / risk
    partial_done: Mapped[bool] = mapped_column(Boolean, default=False)
    partial_qty: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))
    partial_exit_price: Mapped[Decimal | None] = mapped_column(Numeric(28, 10))
    partial_pnl: Mapped[Decimal | None] = mapped_column(Numeric(20, 8))
    partial_r_multiple: Mapped[Decimal | None] = mapped_column(Numeric(10, 4))
    original_risk: Mapped[Decimal | None] = mapped_column(Numeric(20, 8))

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=_now)
    opened_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))