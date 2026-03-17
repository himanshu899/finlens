"""Health-check endpoint."""

from __future__ import annotations

from fastapi import APIRouter
from sqlalchemy import text

from market_data.db.session import AsyncSessionLocal

router = APIRouter(tags=["health"])


@router.get("/health", summary="Service health check")
async def health() -> dict[str, str]:
    """Return ``{"status": "ok"}`` when the service is up."""
    return {"status": "ok"}


@router.get("/health/db", summary="Database connectivity check")
async def health_db() -> dict[str, str]:
    """Verify database connectivity by issuing a lightweight query."""
    try:
        async with AsyncSessionLocal() as session:
            await session.execute(text("SELECT 1"))
        return {"status": "ok", "database": "connected"}
    except Exception as exc:  # noqa: BLE001
        return {"status": "degraded", "database": str(exc)}
