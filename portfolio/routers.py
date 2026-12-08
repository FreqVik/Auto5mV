from uuid import UUID
from fastapi import APIRouter, Depends, HTTPException, status, Query
from typing import Sequence
from sqlalchemy.orm import Session

from data.db import get_db
from portfolio.portfolio import PortfolioNotFoundError, PortfolioService
from portfolio.schemas import (
    PortfolioCreate,
    PortfolioRead,
    PortfolioUpdateWallet,
)

router = APIRouter(
    prefix="/portfolios",
    tags=["portfolios"],
)


@router.post(
    "",
    response_model=PortfolioRead,
    status_code=status.HTTP_201_CREATED,
)
def create_portfolio(
    portfolio_create: PortfolioCreate,
    db: Session = Depends(get_db),
):
    """
    Create a new simulated trading portfolio.
    """
    portfolio_service = PortfolioService(db)
    try:
        return portfolio_service.create_portfolio(
            initial_balance=portfolio_create.initial_balance,
            currency=portfolio_create.currency,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)
        )


@router.get("/{portfolio_id}", response_model=PortfolioRead)
def get_portfolio(
    portfolio_id: UUID,
    db: Session = Depends(get_db),
):
    """
    Retrieve a portfolio by ID.
    """
    portfolio_service = PortfolioService(db)
    try:
        return portfolio_service.get_portfolio(portfolio_id=portfolio_id)
    except PortfolioNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        )


@router.patch("/{portfolio_id}/balance", response_model=PortfolioRead)
def update_wallet_balance(
    portfolio_id: UUID,
    payload: PortfolioUpdateWallet,
    db: Session = Depends(get_db),
):
    """
    Update the wallet balance of a portfolio (e.g., after fills/deposits/withdrawals).
    """
    portfolio_service = PortfolioService(db)
    try:
        return portfolio_service.update_portfolio(
            portfolio_id=portfolio_id,
            wallet_balance=payload.wallet_balance,
        )
    except PortfolioNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)
        )


@router.post("/{portfolio_id}/reset", response_model=PortfolioRead)
def reset_portfolio(
    portfolio_id: UUID,
    db: Session = Depends(get_db),
):
    """
    Reset portfolio wallet balance back to its initial balance.
    """
    portfolio_service = PortfolioService(db)
    try:
        return portfolio_service.reset_portfolio(portfolio_id=portfolio_id)
    except PortfolioNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        )


@router.delete(
    "/{portfolio_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def delete_portfolio(
    portfolio_id: UUID,
    db: Session = Depends(get_db),
):
    """
    Delete a portfolio by ID.
    """
    portfolio_service = PortfolioService(db)
    try:
        portfolio_service.delete_portfolio(portfolio_id=portfolio_id)
    except PortfolioNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        )

@router.get("", response_model=list[PortfolioRead])
def list_portfolios(
    skip: int = Query(0, ge=0, description="Records to skip"),
    limit: int = Query(
        100, ge=1, le=500, description="Max records to retrieve"
    ),
    db: Session = Depends(get_db),
) -> Sequence[PortfolioRead]:
    """Retrieve all simulated trading portfolios with pagination."""
    service = PortfolioService(db)
    return service.list_portfolios(skip=skip, limit=limit)