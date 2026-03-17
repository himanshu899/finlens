"""EOD OHLCV ingestion pipeline.

Fetches the NSE end-of-day bhavcopy for a given trade date, maps each row
to an ``OHLCVDaily`` ORM object and upserts it into TimescaleDB.

After a successful DB write the ingested records are published to the Kafka
``market.nse.ohlcv`` topic via the OHLCV producer.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from market_data.ingestion.nse_client import NSEClient
from market_data.kafka_producers.producer import OHLCVProducer
from market_data.models.ohlcv import OHLCVDaily

logger = logging.getLogger(__name__)

# NSE bhavcopy CSV column → OHLCVDaily field name mappings
_BHAVCOPY_COL_MAP: dict[str, str] = {
    "SYMBOL": "symbol",
    "SERIES": "series",
    "OPEN": "open",
    "HIGH": "high",
    "LOW": "low",
    "CLOSE": "close",
    "PREVCLOSE": "prev_close",
    "TOTTRDQTY": "volume",
    "TOTTRDVAL": "traded_value",
    "ISIN": "isin",
    "TOTALTRADES": "number_of_trades",
    "DELIV_QTY": "deliverable_volume",
    "DELIV_PER": "delivery_pct",
}


def _parse_float(value: str | None) -> float | None:
    if not value or value.strip() in ("-", ""):
        return None
    try:
        return float(value.replace(",", ""))
    except ValueError:
        return None


def _parse_int(value: str | None) -> int | None:
    if not value or value.strip() in ("-", ""):
        return None
    try:
        return int(float(value.replace(",", "")))
    except ValueError:
        return None


def _map_bhavcopy_row(row: dict[str, Any], trade_date: date) -> dict[str, Any] | None:
    """Convert a raw bhavcopy CSV row dict to a dict ready for DB upsert.

    Returns ``None`` if the row is missing required price fields.
    """
    symbol = row.get("SYMBOL", "").strip()
    if not symbol:
        return None

    try:
        open_price = float(row.get("OPEN", "").replace(",", ""))
        high_price = float(row.get("HIGH", "").replace(",", ""))
        low_price = float(row.get("LOW", "").replace(",", ""))
        close_price = float(row.get("CLOSE", "").replace(",", ""))
        volume = int(float(row.get("TOTTRDQTY", "0").replace(",", "")))
    except (ValueError, AttributeError):
        logger.debug("Skipping malformed bhavcopy row for symbol=%s", symbol)
        return None

    return {
        "symbol": symbol,
        "trade_date": trade_date,
        "series": row.get("SERIES", "").strip() or None,
        "open": open_price,
        "high": high_price,
        "low": low_price,
        "close": close_price,
        "prev_close": _parse_float(row.get("PREVCLOSE")),
        "volume": volume,
        "traded_value": _parse_float(row.get("TOTTRDVAL")),
        "isin": row.get("ISIN", "").strip() or None,
        "number_of_trades": _parse_int(row.get("TOTALTRADES")),
        "deliverable_volume": _parse_int(row.get("DELIV_QTY")),
        "delivery_pct": _parse_float(row.get("DELIV_PER")),
    }


def upsert_ohlcv_records(
    session: Session,
    records: list[dict[str, Any]],
) -> int:
    """Bulk-upsert *records* into ``ohlcv_daily`` using PostgreSQL ON CONFLICT.

    Returns the number of rows inserted or updated.
    """
    if not records:
        return 0

    stmt = pg_insert(OHLCVDaily).values(records)
    stmt = stmt.on_conflict_do_update(
        index_elements=["symbol", "trade_date"],
        set_={
            col: stmt.excluded[col]
            for col in (
                "open", "high", "low", "close", "prev_close",
                "volume", "traded_value", "series", "isin",
                "number_of_trades", "deliverable_volume", "delivery_pct",
                "ingested_at",
            )
        },
    )
    result = session.execute(stmt)
    session.commit()
    count: int = result.rowcount if result.rowcount is not None else len(records)
    return count


class EODIngestionPipeline:
    """Orchestrates the full EOD ingestion flow for a single trade date.

    Usage::

        pipeline = EODIngestionPipeline(session=db_session)
        async with NSEClient() as nse:
            result = await pipeline.run(nse_client=nse, trade_date=date.today())
        print(result)
    """

    def __init__(
        self,
        session: Session,
        producer: OHLCVProducer | None = None,
    ) -> None:
        self._session = session
        self._producer = producer

    async def run(
        self,
        nse_client: NSEClient,
        trade_date: date,
        series_filter: set[str] | None = None,
    ) -> dict[str, Any]:
        """Execute the ingestion pipeline for *trade_date*.

        Args:
            nse_client:    An already-connected NSEClient instance.
            trade_date:    The NSE trade date to ingest.
            series_filter: Optional set of NSE series codes to include
                           (e.g. ``{"EQ", "BE"}``).  If ``None`` all series
                           are ingested.

        Returns:
            A summary dict with keys ``trade_date``, ``fetched``,
            ``ingested``, ``skipped``, ``published``.
        """
        started_at = datetime.now(UTC)
        logger.info("EOD ingestion starting for %s", trade_date)

        raw_rows = await nse_client.fetch_eod_bhavcopy(trade_date)
        fetched = len(raw_rows)

        mapped_records: list[dict[str, Any]] = []
        skipped = 0
        for row in raw_rows:
            if series_filter and row.get("SERIES", "").strip() not in series_filter:
                skipped += 1
                continue
            record = _map_bhavcopy_row(row, trade_date)
            if record is None:
                skipped += 1
            else:
                mapped_records.append(record)

        ingested = upsert_ohlcv_records(self._session, mapped_records)

        published = 0
        if self._producer and mapped_records:
            published = await self._producer.publish_batch(mapped_records)

        elapsed = (datetime.now(UTC) - started_at).total_seconds()
        result = {
            "trade_date": str(trade_date),
            "fetched": fetched,
            "ingested": ingested,
            "skipped": skipped,
            "published": published,
            "elapsed_seconds": round(elapsed, 2),
        }
        logger.info("EOD ingestion complete for %s: %s", trade_date, result)
        return result
