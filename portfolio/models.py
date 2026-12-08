from sqlalchemy.orm import Mapped, mapped_column, relationship
import uuid
from data.db import Base
from sqlalchemy import (
    Boolean,
    DateTime,
    ForeignKey,
    String,
    Text,
    UniqueConstraint,
    func,
)
from datetime import datetime
from sqlalchemy import Enum, Numeric, UUID
from decimal import Decimal

class Portfolio(Base):
    __tablename__ = "portfolios"


    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True, 
        index=True, 
        default=uuid.uuid4
        )
    initial_balance: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    wallet_balance: Mapped[Decimal] = mapped_column(Numeric(20, 8), nullable=False)
    currency: Mapped[str] = mapped_column(String(10), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=func.now(), onupdate=func.now())
