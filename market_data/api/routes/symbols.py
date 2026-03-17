"""Symbol master API routes."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from market_data.db.session import get_async_session
from market_data.models.symbol_master import SymbolMaster

router = APIRouter(prefix="/symbols", tags=["symbols"])


class SymbolResponse(BaseModel):
    symbol: str
    isin: str | None
    company_name: str | None
    series: str | None
    industry: str | None
    sector: str | None
    is_active: bool
    in_nifty50: bool
    in_nifty100: bool
    in_nifty500: bool

    model_config = {"from_attributes": True}


@router.get("", summary="List symbol master records")
async def list_symbols(
    session: Annotated[AsyncSession, Depends(get_async_session)],
    active_only: bool = Query(default=True, description="Filter to active symbols only"),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> list[SymbolResponse]:
    """Return paginated symbol master records."""
    stmt = select(SymbolMaster)
    if active_only:
        stmt = stmt.where(SymbolMaster.is_active.is_(True))
    stmt = stmt.order_by(SymbolMaster.symbol).limit(limit).offset(offset)
    result = await session.execute(stmt)
    rows = result.scalars().all()
    return [SymbolResponse.model_validate(r) for r in rows]


@router.get("/{symbol}", summary="Get a single symbol")
async def get_symbol(
    symbol: str,
    session: Annotated[AsyncSession, Depends(get_async_session)],
) -> SymbolResponse:
    """Return details for a specific NSE symbol."""
    stmt = select(SymbolMaster).where(SymbolMaster.symbol == symbol.upper())
    result = await session.execute(stmt)
    row = result.scalar_one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail=f"Symbol '{symbol}' not found")
    return SymbolResponse.model_validate(row)
