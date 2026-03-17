"""Shared pytest fixtures and configuration."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from market_data.models.base import Base


@pytest.fixture(scope="session")
def in_memory_engine():
    """Create an in-memory SQLite engine for unit tests.

    SQLite is used instead of a real Postgres/TimescaleDB instance so that
    tests can run without any external infrastructure.  The hypertable DDL
    calls are skipped automatically because TimescaleDB is not present.
    """
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    # SQLite does not support Postgres-specific types; monkeypatch the
    # corporate_action_type Enum to render as VARCHAR for SQLite.
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture
def db_session(in_memory_engine) -> Session:
    """Return a transactional DB session that is rolled back after each test."""
    SessionFactory = sessionmaker(bind=in_memory_engine, autocommit=False, autoflush=False)
    connection = in_memory_engine.connect()
    transaction = connection.begin()
    session = SessionFactory(bind=connection)

    yield session

    session.close()
    transaction.rollback()
    connection.close()


@pytest.fixture
def test_client(db_session: Session):
    """Return a FastAPI test client with the DB session overridden."""
    from market_data.db.session import get_async_session, get_sync_session
    from market_data.main import create_app

    app = create_app()

    # Override the sync session dependency
    def _override_sync():
        yield db_session

    app.dependency_overrides[get_sync_session] = _override_sync

    with TestClient(app, raise_server_exceptions=False) as client:
        yield client

    app.dependency_overrides.clear()
