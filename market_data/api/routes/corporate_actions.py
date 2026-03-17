"""Corporate actions query routes."""

from __future__ import annotations

from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from market_data.db.session import get_async_session
from market_data.models.corporate_actions import ActionType, CorporateAction

router = APIRouter(prefix="/corporate-actions", tags=["corporate-actions"])


class CorporateActionResponse(BaseModel):
    id: int
    symbol: str
    isin: str | None
    series: str | None
    action_type: ActionType
    ex_date: date
    record_date: date | None
    payment_date: date | None
    ratio_numerator: float | None
    ratio_denominator: float | None
    dividend_amount: float | None
    remarks: str | None

    model_config = {"from_attributes": True}


@router.get("", summary="List corporate actions")
async def list_corporate_actions(
    session: Annotated[AsyncSession, Depends(get_async_session)],
    symbol: str | None = Query(default=None, description="Filter by NSE symbol"),
    action_type: ActionType | None = Query(default=None),
    from_date: date | None = Query(default=None, description="Start ex-date"),
    to_date: date | None = Query(default=None, description="End ex-date"),
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> list[CorporateActionResponse]:
    """Return corporate actions with optional filters."""
    stmt = select(CorporateAction)
    if symbol:
        stmt = stmt.where(CorporateAction.symbol == symbol.upper())
    if action_type:
        stmt = stmt.where(CorporateAction.action_type == action_type)
    if from_date:
        stmt = stmt.where(CorporateAction.ex_date >= from_date)
    if to_date:
        stmt = stmt.where(CorporateAction.ex_date <= to_date)
    stmt = stmt.order_by(CorporateAction.ex_date.desc()).limit(limit).offset(offset)
    result = await session.execute(stmt)
    rows = result.scalars().all()
    return [CorporateActionResponse.model_validate(r) for r in rows]
