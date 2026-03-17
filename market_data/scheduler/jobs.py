"""APScheduler job definitions for scheduled ingestion tasks.

Jobs are triggered by cron expressions defined in ``Settings``.  All jobs
run in the APScheduler thread-pool executor and use synchronous DB sessions
to avoid mixing async and sync code in the scheduler context.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from market_data.config import get_settings
from market_data.db.session import SyncSessionLocal
from market_data.ingestion.corporate_actions_ingestion import CorporateActionsJob
from market_data.ingestion.eod_ingestion import EODIngestionPipeline
from market_data.ingestion.nse_client import NSEClient
from market_data.ingestion.symbol_sync import SymbolSyncJob

logger = logging.getLogger(__name__)


def _run_async(coro: object) -> None:  # type: ignore[type-arg]
    """Run an async coroutine in a new event loop (called from a thread)."""
    asyncio.run(coro)  # type: ignore[arg-type]


def job_eod_ingestion() -> None:
    """Scheduled job: ingest today's EOD bhavcopy from NSE."""
    today = date.today()
    logger.info("[scheduler] EOD ingestion triggered for %s", today)
    with SyncSessionLocal() as session:

        async def _run() -> None:
            async with NSEClient() as nse:
                pipeline = EODIngestionPipeline(session=session)
                result = await pipeline.run(
                    nse_client=nse,
                    trade_date=today,
                    series_filter={"EQ", "BE", "BL"},
                )
                logger.info("[scheduler] EOD ingestion result: %s", result)

        _run_async(_run())


def job_symbol_sync() -> None:
    """Scheduled job: sync NSE symbol master."""
    logger.info("[scheduler] Symbol master sync triggered")
    with SyncSessionLocal() as session:

        async def _run() -> None:
            async with NSEClient() as nse:
                job = SymbolSyncJob(session=session)
                result = await job.run(nse)
                logger.info("[scheduler] Symbol sync result: %s", result)

        _run_async(_run())


def job_corporate_actions() -> None:
    """Scheduled job: ingest corporate actions for last 30 days."""
    logger.info("[scheduler] Corporate actions ingestion triggered")
    with SyncSessionLocal() as session:

        async def _run() -> None:
            async with NSEClient() as nse:
                job = CorporateActionsJob(session=session)
                result = await job.run(nse, lookback_days=30)
                logger.info("[scheduler] Corporate actions result: %s", result)

        _run_async(_run())


def build_scheduler() -> BackgroundScheduler:
    """Build and return a configured BackgroundScheduler (not yet started)."""
    settings = get_settings()
    scheduler = BackgroundScheduler(timezone="Asia/Kolkata")

    scheduler.add_job(
        job_eod_ingestion,
        CronTrigger.from_crontab(settings.eod_ingestion_cron, timezone="Asia/Kolkata"),
        id="eod_ingestion",
        name="NSE EOD bhavcopy ingestion",
        max_instances=1,
        misfire_grace_time=3600,
    )
    scheduler.add_job(
        job_symbol_sync,
        CronTrigger.from_crontab(settings.symbol_sync_cron, timezone="Asia/Kolkata"),
        id="symbol_sync",
        name="NSE symbol master sync",
        max_instances=1,
        misfire_grace_time=3600,
    )
    scheduler.add_job(
        job_corporate_actions,
        CronTrigger.from_crontab(settings.corporate_actions_cron, timezone="Asia/Kolkata"),
        id="corporate_actions",
        name="NSE corporate actions ingestion",
        max_instances=1,
        misfire_grace_time=3600,
    )

    return scheduler
