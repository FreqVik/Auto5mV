from decimal import Decimal
from uuid import UUID
from sqlalchemy.orm import Session
from .models import Portfolio
from collections.abc import Sequence
from sqlalchemy import select

class PortfolioNotFoundError(Exception):
    def __init__(self, message: str = "Portfolio not found"):
        self.message = message
        super().__init__(self.message)


class PortfolioService:
    """
    Handles portfolio-level account calculations.

    Position opening, closing, and trade execution should be handled
    separately by the position/order execution service.
    """

    def __init__(self, db: Session):
        self.db = db

    def create_portfolio(
        self,
        initial_balance: Decimal,
        currency: str = "USDT",
    ) -> Portfolio:
        """
        Create a new simulated trading portfolio.
        """
        if initial_balance <= Decimal("0"):
            raise ValueError("Initial balance must be greater than zero")

        portfolio = Portfolio(
            initial_balance=initial_balance,
            wallet_balance=initial_balance,
            currency=currency,
        )

        self.db.add(portfolio)
        self.db.commit()
        self.db.refresh(portfolio)

        return portfolio

    def get_portfolio(
        self,
        portfolio_id: UUID | str,
        ) -> Portfolio:
        """Retrieve a portfolio by UUID or valid UUID string."""
        # Ensure portfolio_id is always a Python uuid.UUID instance
        if isinstance(portfolio_id, str):
            try:
                portfolio_id = UUID(portfolio_id)
            except ValueError:
                raise PortfolioNotFoundError(f"Invalid UUID: {portfolio_id}")

        portfolio = self.db.get(Portfolio, portfolio_id)

        if portfolio is None:
            raise PortfolioNotFoundError(f"Portfolio {portfolio_id} not found")

        return portfolio

    def update_wallet_balance(
        self,
        portfolio_id: UUID | str,
        wallet_balance: Decimal,
    ) -> Portfolio:
        """
        Update only the wallet balance (e.g., after trade fills or cash flow).
        """
        if wallet_balance < Decimal("0"):
            raise ValueError("Wallet balance cannot be negative")

        portfolio = self.get_portfolio(portfolio_id)
        portfolio.wallet_balance = wallet_balance

        self.db.commit()
        self.db.refresh(portfolio)

        return portfolio

    def reset_portfolio(
        self,
        portfolio_id: UUID | str,
    ) -> Portfolio:
        """
        Reset the active wallet balance back to its original initial balance.
        """
        portfolio = self.get_portfolio(portfolio_id)
        portfolio.wallet_balance = portfolio.initial_balance

        self.db.commit()
        self.db.refresh(portfolio)

        return portfolio

    def update_portfolio(
        self,
        portfolio_id: UUID | str,
        wallet_balance: Decimal | None = None,
        currency: str | None = None,
    ) -> Portfolio:
        """
        Update portfolio mutable metadata and wallet balance.
        """
        portfolio = self.get_portfolio(portfolio_id)

        if wallet_balance is not None:
            if wallet_balance < Decimal("0"):
                raise ValueError("Wallet balance cannot be negative")
            portfolio.wallet_balance = wallet_balance

        if currency is not None:
            portfolio.currency = currency

        self.db.commit()
        self.db.refresh(portfolio)

        return portfolio

    def delete_portfolio(
        self,
        portfolio_id: UUID | str,
    ) -> None:
        """
        Delete a portfolio by ID.
        """
        portfolio = self.get_portfolio(portfolio_id)

        self.db.delete(portfolio)
        self.db.commit()

    def list_portfolios(
        self,
        skip: int = 0,
        limit: int = 100,
    ) -> Sequence[Portfolio]:
        """Retrieve a paginated list of all portfolios."""
        statement = (
            select(Portfolio)
            .order_by(Portfolio.created_at.desc())
            .offset(skip)
            .limit(limit)
        )
        result = self.db.execute(statement)
        return result.scalars().all()