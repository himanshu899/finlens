"""Corporate actions ingestion job.

Fetches NSE corporate actions for a configurable date window, maps each
record to a ``CorporateAction`` ORM object, and upserts into Postgres.
After DB writes, events are published to Kafka.
"""

from __future__ import annotations

import logging
import re
from datetime import date, timedelta
from typing import Any

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from market_data.ingestion.nse_client import NSEClient
from market_data.kafka_producers.producer import CorporateActionsProducer
from market_data.models.corporate_actions import ActionType, CorporateAction

logger = logging.getLogger(__name__)


def _parse_date(value: str | None) -> date | None:
    if not value:
        return None
    for fmt in ("%d-%b-%Y", "%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            import datetime as _dt
            return _dt.datetime.strptime(value.strip(), fmt).date()
        except (ValueError, AttributeError):
            continue
    return None


def _detect_action_type(purpose: str) -> ActionType:
    """Infer ActionType from the NSE ``purpose`` / ``subject`` field."""
    upper = purpose.upper()
    if "DIVIDEND" in upper or "DIVD" in upper:
        return ActionType.DIVIDEND
    if "BONUS" in upper:
        return ActionType.BONUS
    if "SPLIT" in upper or "STOCK SUBDIVISION" in upper:
        return ActionType.SPLIT
    if "RIGHTS" in upper or "RIGHT" in upper:
        return ActionType.RIGHTS
    if "DEMERGER" in upper or "SPIN-OFF" in upper or "SPINOFF" in upper:
        return ActionType.DEMERGER
    if "MERGER" in upper or "AMALGAMATION" in upper:
        return ActionType.MERGER
    if "NAME CHANGE" in upper or "NAMECHANGE" in upper:
        return ActionType.NAME_CHANGE
    return ActionType.OTHER


def _parse_bonus_split_ratio(purpose: str) -> tuple[float | None, float | None]:
    """Extract numerator and denominator from strings like '1:2' or '5:4'."""
    match = re.search(r"(\d+(?:\.\d+)?)\s*:\s*(\d+(?:\.\d+)?)", purpose)
    if match:
        return float(match.group(1)), float(match.group(2))
    return None, None


def _parse_dividend_amount(purpose: str) -> float | None:
    """Extract INR dividend amount from strings like 'Rs. 5.00 per share'."""
    match = re.search(r"(?:rs\.?|inr|₹)\s*([\d,]+(?:\.\d+)?)", purpose, re.IGNORECASE)
    if match:
        try:
            return float(match.group(1).replace(",", ""))
        except ValueError:
            pass
    return None


def _map_corporate_action_row(row: dict[str, Any]) -> dict[str, Any] | None:
    """Map a raw NSE corporate action dict to a DB upsert dict."""
    symbol = (row.get("symbol") or row.get("SYMBOL") or "").strip()
    if not symbol:
        return None

    purpose = (
        row.get("purpose") or row.get("subject") or row.get("PURPOSE") or ""
    ).strip()
    if not purpose:
        return None

    ex_date_str = (
        row.get("exDate") or row.get("ex_date") or row.get("EX DATE") or ""
    ).strip()
    ex_date = _parse_date(ex_date_str)
    if ex_date is None:
        logger.debug("Skipping corporate action with no ex_date: symbol=%s", symbol)
        return None

    action_type = _detect_action_type(purpose)
    numerator, denominator = None, None
    dividend_amount = None

    if action_type in (ActionType.BONUS, ActionType.SPLIT):
        numerator, denominator = _parse_bonus_split_ratio(purpose)
    elif action_type == ActionType.DIVIDEND:
        dividend_amount = _parse_dividend_amount(purpose)

    return {
        "symbol": symbol,
        "isin": (row.get("isin") or row.get("ISIN") or "").strip() or None,
        "series": (row.get("series") or row.get("SERIES") or "").strip() or None,
        "action_type": action_type,
        "ex_date": ex_date,
        "record_date": _parse_date(row.get("recordDate") or row.get("record_date")),
        "payment_date": _parse_date(row.get("bcStartDate") or row.get("payment_date")),
        "ratio_numerator": numerator,
        "ratio_denominator": denominator,
        "dividend_amount": dividend_amount,
        "remarks": purpose[:2000] if purpose else None,
    }


def upsert_corporate_actions(session: Session, records: list[dict[str, Any]]) -> int:
    """Bulk-upsert corporate action records.  Returns row count."""
    if not records:
        return 0

    stmt = pg_insert(CorporateAction).values(records)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_corporate_actions_symbol_type_exdate",
        set_={
            col: stmt.excluded[col]
            for col in (
                "isin", "series", "record_date", "payment_date",
                "ratio_numerator", "ratio_denominator",
                "dividend_amount", "remarks", "ingested_at",
            )
        },
    )
    result = session.execute(stmt)
    session.commit()
    return result.rowcount if result.rowcount is not None else len(records)


class CorporateActionsJob:
    """Ingests NSE corporate actions for a rolling date window.

    Usage::

        job = CorporateActionsJob(session=db_session)
        async with NSEClient() as nse:
            result = await job.run(nse, lookback_days=30)
    """

    def __init__(
        self,
        session: Session,
        producer: CorporateActionsProducer | None = None,
    ) -> None:
        self._session = session
        self._producer = producer

    async def run(
        self,
        nse_client: NSEClient,
        lookback_days: int = 30,
        to_date: date | None = None,
    ) -> dict[str, Any]:
        """Fetch and ingest corporate actions.

        Args:
            nse_client:    Connected NSEClient.
            lookback_days: How many calendar days back to query NSE.
            to_date:       End of the date window (defaults to today).

        Returns a summary dict.
        """
        to_dt = to_date or date.today()
        from_dt = to_dt - timedelta(days=lookback_days)

        logger.info(
            "Corporate actions ingestion: %s → %s", from_dt, to_dt
        )
        raw_rows = await nse_client.fetch_corporate_actions(from_dt, to_dt)

        records: list[dict[str, Any]] = []
        skipped = 0
        for row in raw_rows:
            mapped = _map_corporate_action_row(row)
            if mapped is None:
                skipped += 1
            else:
                records.append(mapped)

        upserted = upsert_corporate_actions(self._session, records)

        published = 0
        if self._producer and records:
            published = await self._producer.publish_batch(records)

        result = {
            "from_date": str(from_dt),
            "to_date": str(to_dt),
            "fetched": len(raw_rows),
            "upserted": upserted,
            "skipped": skipped,
            "published": published,
        }
        logger.info("Corporate actions ingestion complete: %s", result)
        return result
