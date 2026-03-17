"""Ingest trigger routes – allow manual triggering of ingestion jobs."""

from __future__ import annotations

from datetime import date
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from market_data.db.session import get_sync_session
from market_data.ingestion.corporate_actions_ingestion import CorporateActionsJob
from market_data.ingestion.eod_ingestion import EODIngestionPipeline
from market_data.ingestion.nse_client import NSEClient, NSEClientError
from market_data.ingestion.symbol_sync import SymbolSyncJob

router = APIRouter(prefix="/ingest", tags=["ingest"])


@router.post("/eod", summary="Trigger EOD bhavcopy ingestion for a specific date")
async def trigger_eod_ingestion(
    session: Annotated[Session, Depends(get_sync_session)],
    trade_date: date = Query(..., description="Trade date to ingest (YYYY-MM-DD)"),
    series: str = Query(
        default="EQ,BE,BL",
        description="Comma-separated NSE series to include (empty = all)",
    ),
) -> dict[str, Any]:
    """Manually trigger EOD OHLCV ingestion for *trade_date*.

    This endpoint is useful for back-filling missing dates.
    """
    series_filter: set[str] | None = (
        {s.strip().upper() for s in series.split(",") if s.strip()} if series else None
    )
    try:
        async with NSEClient() as nse:
            pipeline = EODIngestionPipeline(session=session)
            result = await pipeline.run(
                nse_client=nse,
                trade_date=trade_date,
                series_filter=series_filter,
            )
        return result
    except NSEClientError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("/symbols", summary="Trigger symbol master sync")
async def trigger_symbol_sync(
    session: Annotated[Session, Depends(get_sync_session)],
) -> dict[str, Any]:
    """Manually trigger a full symbol master sync from NSE."""
    try:
        async with NSEClient() as nse:
            job = SymbolSyncJob(session=session)
            result = await job.run(nse)
        return result
    except NSEClientError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("/corporate-actions", summary="Trigger corporate actions ingestion")
async def trigger_corporate_actions(
    session: Annotated[Session, Depends(get_sync_session)],
    lookback_days: int = Query(
        default=30,
        ge=1,
        le=365,
        description="Number of calendar days to look back",
    ),
) -> dict[str, Any]:
    """Manually trigger corporate actions ingestion for a rolling window."""
    try:
        async with NSEClient() as nse:
            job = CorporateActionsJob(session=session)
            result = await job.run(nse, lookback_days=lookback_days)
        return result
    except NSEClientError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
