"""Avro-like message schemas for Kafka topics.

We use plain Python dataclasses serialised to JSON (via ``orjson``) rather
than Avro/Schema Registry to keep the dependency footprint small.  Each
schema class validates required fields and provides a ``to_bytes()`` helper
for the Kafka producer.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import orjson


def _now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _new_event_id() -> str:
    return str(uuid.uuid4())


@dataclass
class OHLCVEvent:
    """Kafka event emitted for each ingested OHLCV bar."""

    symbol: str
    trade_date: str          # ISO-8601 date string e.g. "2024-03-15"
    open: float
    high: float
    low: float
    close: float
    volume: int
    event_id: str = field(default_factory=_new_event_id)
    event_time: str = field(default_factory=_now_iso)
    series: str | None = None
    prev_close: float | None = None
    traded_value: float | None = None
    isin: str | None = None
    number_of_trades: int | None = None

    def to_bytes(self) -> bytes:
        return orjson.dumps(
            {k: v for k, v in self.__dict__.items() if v is not None}
        )

    @property
    def key(self) -> bytes:
        """Kafka message key – ensures ordering per symbol within a partition."""
        return self.symbol.encode()


@dataclass
class SymbolMasterEvent:
    """Kafka event emitted when a symbol's master record changes."""

    symbol: str
    isin: str | None
    company_name: str | None
    series: str | None
    event_id: str = field(default_factory=_new_event_id)
    event_time: str = field(default_factory=_now_iso)
    industry: str | None = None
    sector: str | None = None
    is_active: bool = True
    in_nifty50: bool = False
    in_nifty100: bool = False
    in_nifty500: bool = False

    def to_bytes(self) -> bytes:
        return orjson.dumps(self.__dict__)

    @property
    def key(self) -> bytes:
        return self.symbol.encode()


@dataclass
class CorporateActionEvent:
    """Kafka event emitted for each ingested corporate action."""

    symbol: str
    action_type: str   # ActionType enum value string
    ex_date: str       # ISO-8601 date string
    event_id: str = field(default_factory=_new_event_id)
    event_time: str = field(default_factory=_now_iso)
    isin: str | None = None
    ratio_numerator: float | None = None
    ratio_denominator: float | None = None
    dividend_amount: float | None = None
    remarks: str | None = None

    def to_bytes(self) -> bytes:
        return orjson.dumps(
            {k: v for k, v in self.__dict__.items() if v is not None}
        )

    @property
    def key(self) -> bytes:
        return self.symbol.encode()


def ohlcv_event_from_record(record: dict[str, Any]) -> OHLCVEvent:
    """Build an OHLCVEvent from a DB upsert record dict."""
    trade_date = record["trade_date"]
    if not isinstance(trade_date, str):
        trade_date = str(trade_date)
    return OHLCVEvent(
        symbol=record["symbol"],
        trade_date=trade_date,
        open=float(record["open"]),
        high=float(record["high"]),
        low=float(record["low"]),
        close=float(record["close"]),
        volume=int(record["volume"]),
        series=record.get("series"),
        prev_close=record.get("prev_close"),
        traded_value=record.get("traded_value"),
        isin=record.get("isin"),
        number_of_trades=record.get("number_of_trades"),
    )


def symbol_event_from_record(record: dict[str, Any]) -> SymbolMasterEvent:
    """Build a SymbolMasterEvent from a symbol sync record dict."""
    return SymbolMasterEvent(
        symbol=record["symbol"],
        isin=record.get("isin"),
        company_name=record.get("company_name"),
        series=record.get("series"),
        industry=record.get("industry"),
        sector=record.get("sector"),
        is_active=record.get("is_active", True),
        in_nifty50=record.get("in_nifty50", False),
        in_nifty100=record.get("in_nifty100", False),
        in_nifty500=record.get("in_nifty500", False),
    )


def corporate_action_event_from_record(record: dict[str, Any]) -> CorporateActionEvent:
    """Build a CorporateActionEvent from a corporate actions record dict."""
    ex_date = record["ex_date"]
    if not isinstance(ex_date, str):
        ex_date = str(ex_date)
    action_type = record["action_type"]
    if hasattr(action_type, "value"):
        action_type = action_type.value
    return CorporateActionEvent(
        symbol=record["symbol"],
        action_type=str(action_type),
        ex_date=ex_date,
        isin=record.get("isin"),
        ratio_numerator=record.get("ratio_numerator"),
        ratio_denominator=record.get("ratio_denominator"),
        dividend_amount=record.get("dividend_amount"),
        remarks=record.get("remarks"),
    )
