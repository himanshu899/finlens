"""NSE Symbol Master model.

Holds the reference data for every tradable instrument on NSE.
Synced daily before market open.
"""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import Boolean, Date, DateTime, Index, String, func
from sqlalchemy.orm import Mapped, mapped_column

from market_data.models.base import Base


class SymbolMaster(Base):
    """Canonical reference for an NSE instrument."""

    __tablename__ = "symbol_master"

    # ── Primary key ───────────────────────────────────────────────────────────
    symbol: Mapped[str] = mapped_column(String(20), primary_key=True)

    # ── Identity ──────────────────────────────────────────────────────────────
    isin: Mapped[str | None] = mapped_column(String(12), index=True)
    company_name: Mapped[str | None] = mapped_column(String(200))
    series: Mapped[str | None] = mapped_column(String(10))

    # ── Sector / industry ─────────────────────────────────────────────────────
    industry: Mapped[str | None] = mapped_column(String(100))
    macro_sector: Mapped[str | None] = mapped_column(String(100))
    sector: Mapped[str | None] = mapped_column(String(100))
    basic_industry: Mapped[str | None] = mapped_column(String(100))

    # ── Lifecycle ─────────────────────────────────────────────────────────────
    date_of_listing: Mapped[date | None] = mapped_column(Date)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    delisting_date: Mapped[date | None] = mapped_column(Date)

    # ── Index membership ──────────────────────────────────────────────────────
    in_nifty50: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    in_nifty100: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    in_nifty500: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)

    # ── Audit ─────────────────────────────────────────────────────────────────
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )

    __table_args__ = (Index("ix_symbol_master_company_name", "company_name"),)

    def __repr__(self) -> str:
        return f"<SymbolMaster {self.symbol} isin={self.isin}>"
