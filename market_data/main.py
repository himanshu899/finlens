"""FastAPI application factory for the FinLens Market Data Service."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

import structlog
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from market_data.api.routes.corporate_actions import router as corporate_actions_router
from market_data.api.routes.health import router as health_router
from market_data.api.routes.ingest import router as ingest_router
from market_data.api.routes.ohlcv import router as ohlcv_router
from market_data.api.routes.symbols import router as symbols_router
from market_data.config import get_settings
from market_data.scheduler.jobs import build_scheduler

_settings = get_settings()

# ── Structured logging ────────────────────────────────────────────────────────
structlog.configure(
    wrapper_class=structlog.make_filtering_bound_logger(
        logging.getLevelName(_settings.log_level)
    ),
)
logging.basicConfig(
    level=_settings.log_level,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)


# ── Lifespan ──────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Start the APScheduler on application startup; stop it on shutdown."""
    scheduler = build_scheduler()
    scheduler.start()
    app.state.scheduler = scheduler

    yield

    scheduler.shutdown(wait=False)


# ── Application factory ───────────────────────────────────────────────────────

def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    app = FastAPI(
        title="FinLens Market Data Service",
        description=(
            "NSE EOD ingestion, TimescaleDB OHLCV pipeline, "
            "symbol master sync, corporate actions, and Kafka publishing."
        ),
        version="0.1.0",
        lifespan=lifespan,
        docs_url="/docs",
        redoc_url="/redoc",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    prefix = _settings.api_prefix
    app.include_router(health_router)
    app.include_router(symbols_router, prefix=prefix)
    app.include_router(ohlcv_router, prefix=prefix)
    app.include_router(corporate_actions_router, prefix=prefix)
    app.include_router(ingest_router, prefix=prefix)

    return app


app = create_app()
