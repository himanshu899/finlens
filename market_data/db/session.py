"""Database session factories for sync and async access."""

from __future__ import annotations

from typing import Generator

from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker

from market_data.config import get_settings

_settings = get_settings()

# ── Synchronous engine (used by Alembic + scheduler jobs) ────────────────────
sync_engine = create_engine(
    _settings.database_url,
    pool_size=_settings.db_pool_size,
    max_overflow=_settings.db_max_overflow,
    pool_pre_ping=True,
    echo=_settings.app_env == "development",
)

SyncSessionLocal = sessionmaker(
    bind=sync_engine,
    autocommit=False,
    autoflush=False,
    expire_on_commit=False,
)

# ── Async engine (used by FastAPI request handlers) ───────────────────────────
async_engine = create_async_engine(
    _settings.async_database_url,
    pool_size=_settings.db_pool_size,
    max_overflow=_settings.db_max_overflow,
    pool_pre_ping=True,
    echo=_settings.app_env == "development",
)

AsyncSessionLocal = async_sessionmaker(
    bind=async_engine,
    class_=AsyncSession,
    autocommit=False,
    autoflush=False,
    expire_on_commit=False,
)


def get_sync_session() -> Generator[Session, None, None]:
    """Dependency / context manager for synchronous DB sessions."""
    with SyncSessionLocal() as session:
        yield session


async def get_async_session() -> AsyncSession:
    """FastAPI dependency for async DB sessions."""
    async with AsyncSessionLocal() as session:
        yield session  # type: ignore[misc]
