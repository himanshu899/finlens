"""OHLCV (Open/High/Low/Close/Volume) time-series model.

The underlying Postgres table is converted into a TimescaleDB hypertable
partitioned on ``trade_date``.  See ``market_data/db/hypertables.py`` for
the DDL that creates the hypertable after Alembic has created the plain table.
"""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    Index,
    Numeric,
    String,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from market_data.models.base import Base


class OHLCVDaily(Base):
    """End-of-day OHLCV bar for an NSE symbol.

    Primary key is a composite of (symbol, trade_date) so that re-ingestion
    is idempotent via ON CONFLICT DO UPDATE.
    """

    __tablename__ = "ohlcv_daily"

    # ── Primary key ──────────────────────────────────────────────────────────
    symbol: Mapped[str] = mapped_column(String(20), primary_key=True)
    trade_date: Mapped[date] = mapped_column(Date, primary_key=True)

    # ── Price fields ─────────────────────────────────────────────────────────
    open: Mapped[float] = mapped_column(Numeric(18, 4), nullable=False)
    high: Mapped[float] = mapped_column(Numeric(18, 4), nullable=False)
    low: Mapped[float] = mapped_column(Numeric(18, 4), nullable=False)
    close: Mapped[float] = mapped_column(Numeric(18, 4), nullable=False)
    prev_close: Mapped[float | None] = mapped_column(Numeric(18, 4))

    # ── Volume / value ────────────────────────────────────────────────────────
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    traded_value: Mapped[float | None] = mapped_column(Numeric(24, 4))

    # ── Market metadata ───────────────────────────────────────────────────────
    series: Mapped[str | None] = mapped_column(String(10))          # EQ, BE, BL …
    isin: Mapped[str | None] = mapped_column(String(12))
    number_of_trades: Mapped[int | None] = mapped_column(BigInteger)
    deliverable_volume: Mapped[int | None] = mapped_column(BigInteger)
    delivery_pct: Mapped[float | None] = mapped_column(Numeric(6, 2))

    # ── Audit ─────────────────────────────────────────────────────────────────
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    # ── Constraints / indexes ─────────────────────────────────────────────────
    __table_args__ = (
        UniqueConstraint("symbol", "trade_date", name="uq_ohlcv_daily_symbol_trade_date"),
        Index("ix_ohlcv_daily_trade_date", "trade_date"),
        Index("ix_ohlcv_daily_isin", "isin"),
    )

    def __repr__(self) -> str:
        return f"<OHLCVDaily {self.symbol} {self.trade_date} close={self.close}>"
