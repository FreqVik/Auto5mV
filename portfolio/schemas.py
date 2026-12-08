from datetime import datetime
from decimal import Decimal
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field


# ============================================================
# BASE & SHARED
# ============================================================

class PortfolioBase(BaseModel):
    currency: str = Field(
        default="USDT",
        min_length=1,
        max_length=10,
    )


# ============================================================
# CREATE & READ
# ============================================================

class PortfolioCreate(PortfolioBase):
    initial_balance: Decimal = Field(
        ...,
        gt=Decimal("0"),
        max_digits=20,
        decimal_places=8,
    )


class PortfolioRead(PortfolioBase):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    initial_balance: Decimal
    wallet_balance: Decimal
    created_at: datetime
    updated_at: datetime


# ============================================================
# UPDATES
# ============================================================

class PortfolioUpdateWallet(BaseModel):
    """Used for balance adjustments (deposits, deductions, fills)."""
    wallet_balance: Decimal = Field(
        ...,
        ge=Decimal("0"),  # Allowed to reach 0.0
        max_digits=20,
        decimal_places=8,
    )


class PortfolioUpdate(BaseModel):
    """Generic full/partial update schema if needed."""
    wallet_balance: Decimal | None = Field(
        default=None,
        ge=Decimal("0"),
        max_digits=20,
        decimal_places=8,
    )
    currency: str | None = Field(
        default=None,
        min_length=1,
        max_length=10,
    )