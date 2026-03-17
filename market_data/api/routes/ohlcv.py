"""OHLCV query and manual ingest-trigger routes."""

from __future__ import annotations

from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from market_data.db.session import get_async_session
from market_data.models.ohlcv import OHLCVDaily

router = APIRouter(prefix="/ohlcv", tags=["ohlcv"])


class OHLCVResponse(BaseModel):
    symbol: str
    trade_date: date
    open: float
    high: float
    low: float
    close: float
    volume: int
    prev_close: float | None
    traded_value: float | None
    series: str | None
    isin: str | None
    number_of_trades: int | None
    deliverable_volume: int | None
    delivery_pct: float | None

    model_config = {"from_attributes": True}


@router.get("/{symbol}", summary="Get OHLCV history for a symbol")
async def get_ohlcv(
    symbol: str,
    session: Annotated[AsyncSession, Depends(get_async_session)],
    from_date: date = Query(..., description="Start date (YYYY-MM-DD)"),
    to_date: date = Query(..., description="End date (YYYY-MM-DD)"),
) -> list[OHLCVResponse]:
    """Return EOD OHLCV bars for *symbol* between *from_date* and *to_date*.

    Dates are inclusive.  Maximum 365 days per request.
    """
    if (to_date - from_date).days > 365:
        raise HTTPException(
            status_code=400,
            detail="Date range exceeds 365 days.  Use smaller windows.",
        )
    if from_date > to_date:
        raise HTTPException(status_code=400, detail="from_date must be ≤ to_date")

    stmt = (
        select(OHLCVDaily)
        .where(
            OHLCVDaily.symbol == symbol.upper(),
            OHLCVDaily.trade_date >= from_date,
            OHLCVDaily.trade_date <= to_date,
        )
        .order_by(OHLCVDaily.trade_date)
    )
    result = await session.execute(stmt)
    rows = result.scalars().all()
    return [OHLCVResponse.model_validate(r) for r in rows]


@router.get("", summary="List OHLCV bars for a specific date")
async def list_ohlcv_by_date(
    session: Annotated[AsyncSession, Depends(get_async_session)],
    trade_date: date = Query(..., description="Trade date (YYYY-MM-DD)"),
    series: str | None = Query(default=None, description="NSE series filter e.g. EQ"),
    limit: int = Query(default=500, ge=1, le=5000),
    offset: int = Query(default=0, ge=0),
) -> list[OHLCVResponse]:
    """Return all OHLCV bars for a given *trade_date*, optionally filtered by series."""
    stmt = select(OHLCVDaily).where(OHLCVDaily.trade_date == trade_date)
    if series:
        stmt = stmt.where(OHLCVDaily.series == series.upper())
    stmt = stmt.order_by(OHLCVDaily.symbol).limit(limit).offset(offset)
    result = await session.execute(stmt)
    rows = result.scalars().all()
    return [OHLCVResponse.model_validate(r) for r in rows]
