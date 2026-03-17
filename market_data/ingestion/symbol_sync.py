"""Symbol master sync job.

Fetches the NSE equity master and upserts every record into
``symbol_master``.  Also queries NSE index-constituent endpoints to populate
``in_nifty50``, ``in_nifty100``, and ``in_nifty500`` flags.

After DB writes, changed symbols are published to the Kafka
``market.nse.symbol_master`` topic.
"""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from market_data.ingestion.nse_client import NSEClient
from market_data.kafka_producers.producer import SymbolProducer
from market_data.models.symbol_master import SymbolMaster

logger = logging.getLogger(__name__)


def _parse_date(value: str | None) -> date | None:
    if not value:
        return None
    for fmt in ("%d-%b-%Y", "%d/%m/%Y", "%Y-%m-%d"):
        try:
            return date.fromisoformat(value) if fmt == "%Y-%m-%d" else __import__(
                "datetime"
            ).datetime.strptime(value, fmt).date()
        except (ValueError, AttributeError):
            continue
    return None


def _map_equity_master_row(
    row: dict[str, Any],
    nifty50_set: set[str],
    nifty100_set: set[str],
    nifty500_set: set[str],
) -> dict[str, Any] | None:
    """Map an NSE equity master row to a SymbolMaster upsert dict."""
    symbol = (row.get("symbol") or row.get("SYMBOL") or "").strip()
    if not symbol:
        return None

    return {
        "symbol": symbol,
        "isin": (row.get("isin") or row.get("ISIN") or "").strip() or None,
        "company_name": (row.get("companyName") or row.get("NAME OF COMPANY") or "").strip() or None,
        "series": (row.get("series") or row.get("SERIES") or "").strip() or None,
        "industry": (row.get("industry") or "").strip() or None,
        "macro_sector": (row.get("macroSector") or "").strip() or None,
        "sector": (row.get("sector") or "").strip() or None,
        "basic_industry": (row.get("basicIndustry") or "").strip() or None,
        "date_of_listing": _parse_date(row.get("listingDate") or row.get("DATE OF LISTING")),
        "is_active": True,
        "in_nifty50": symbol in nifty50_set,
        "in_nifty100": symbol in nifty100_set,
        "in_nifty500": symbol in nifty500_set,
    }


def upsert_symbols(session: Session, records: list[dict[str, Any]]) -> int:
    """Bulk-upsert symbol master records.  Returns row count."""
    if not records:
        return 0

    stmt = pg_insert(SymbolMaster).values(records)
    stmt = stmt.on_conflict_do_update(
        index_elements=["symbol"],
        set_={
            col: stmt.excluded[col]
            for col in (
                "isin", "company_name", "series",
                "industry", "macro_sector", "sector", "basic_industry",
                "date_of_listing", "is_active",
                "in_nifty50", "in_nifty100", "in_nifty500",
            )
        },
    )
    result = session.execute(stmt)
    session.commit()
    return result.rowcount if result.rowcount is not None else len(records)


class SymbolSyncJob:
    """Synchronises the NSE symbol master into TimescaleDB.

    Usage::

        job = SymbolSyncJob(session=db_session)
        async with NSEClient() as nse:
            result = await job.run(nse)
    """

    def __init__(
        self,
        session: Session,
        producer: SymbolProducer | None = None,
    ) -> None:
        self._session = session
        self._producer = producer

    async def run(self, nse_client: NSEClient) -> dict[str, Any]:
        """Run the symbol sync and return a summary dict."""
        logger.info("Symbol master sync starting")

        # Fetch equity master and index constituents concurrently.
        import asyncio

        equity_master_task = asyncio.create_task(nse_client.fetch_equity_master())
        nifty50_task = asyncio.create_task(nse_client.fetch_index_constituents("NIFTY 50"))
        nifty100_task = asyncio.create_task(nse_client.fetch_index_constituents("NIFTY 100"))
        nifty500_task = asyncio.create_task(nse_client.fetch_index_constituents("NIFTY 500"))

        equity_rows, nifty50, nifty100, nifty500 = await asyncio.gather(
            equity_master_task,
            nifty50_task,
            nifty100_task,
            nifty500_task,
            return_exceptions=True,
        )

        # Handle potential exceptions from individual tasks gracefully.
        if isinstance(equity_rows, Exception):
            logger.error("Failed to fetch equity master: %s", equity_rows)
            return {"status": "error", "error": str(equity_rows)}

        nifty50_set: set[str] = set(nifty50) if not isinstance(nifty50, Exception) else set()
        nifty100_set: set[str] = set(nifty100) if not isinstance(nifty100, Exception) else set()
        nifty500_set: set[str] = set(nifty500) if not isinstance(nifty500, Exception) else set()

        if isinstance(nifty50, Exception):
            logger.warning("Could not fetch Nifty 50 constituents: %s", nifty50)
        if isinstance(nifty100, Exception):
            logger.warning("Could not fetch Nifty 100 constituents: %s", nifty100)
        if isinstance(nifty500, Exception):
            logger.warning("Could not fetch Nifty 500 constituents: %s", nifty500)

        records: list[dict[str, Any]] = []
        skipped = 0
        for row in equity_rows:
            mapped = _map_equity_master_row(row, nifty50_set, nifty100_set, nifty500_set)
            if mapped is None:
                skipped += 1
            else:
                records.append(mapped)

        upserted = upsert_symbols(self._session, records)

        published = 0
        if self._producer and records:
            published = await self._producer.publish_batch(records)

        result = {
            "status": "ok",
            "fetched": len(equity_rows),
            "upserted": upserted,
            "skipped": skipped,
            "published": published,
            "nifty50_count": len(nifty50_set),
            "nifty100_count": len(nifty100_set),
            "nifty500_count": len(nifty500_set),
        }
        logger.info("Symbol master sync complete: %s", result)
        return result
