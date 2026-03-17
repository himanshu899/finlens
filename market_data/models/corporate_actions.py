"""Corporate Actions model.

Captures dividends, bonuses, splits, rights issues, mergers, and
name-changes published by NSE.  Used downstream by the portfolio service
to adjust cost basis.
"""

from __future__ import annotations

import enum
from datetime import date, datetime

from sqlalchemy import (
    Date,
    DateTime,
    Enum,
    Index,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from market_data.models.base import Base


class ActionType(str, enum.Enum):
    DIVIDEND = "DIVIDEND"
    BONUS = "BONUS"
    SPLIT = "SPLIT"
    RIGHTS = "RIGHTS"
    MERGER = "MERGER"
    DEMERGER = "DEMERGER"
    NAME_CHANGE = "NAME_CHANGE"
    OTHER = "OTHER"


class CorporateAction(Base):
    """A single corporate action event for an NSE symbol."""

    __tablename__ = "corporate_actions"

    # ── Primary key ───────────────────────────────────────────────────────────
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)

    # ── Identity ──────────────────────────────────────────────────────────────
    symbol: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    isin: Mapped[str | None] = mapped_column(String(12))
    series: Mapped[str | None] = mapped_column(String(10))

    # ── Action type ───────────────────────────────────────────────────────────
    action_type: Mapped[ActionType] = mapped_column(
        Enum(ActionType, name="corporate_action_type"), nullable=False
    )

    # ── Key dates ─────────────────────────────────────────────────────────────
    ex_date: Mapped[date] = mapped_column(Date, nullable=False)
    record_date: Mapped[date | None] = mapped_column(Date)
    payment_date: Mapped[date | None] = mapped_column(Date)

    # ── Numeric details (interpretation depends on action_type) ───────────────
    ratio_numerator: Mapped[float | None] = mapped_column(
        Numeric(18, 6), comment="e.g. 1 (for 1:2 split numerator)"
    )
    ratio_denominator: Mapped[float | None] = mapped_column(
        Numeric(18, 6), comment="e.g. 2 (for 1:2 split denominator)"
    )
    dividend_amount: Mapped[float | None] = mapped_column(
        Numeric(18, 4), comment="Dividend per share in INR"
    )

    # ── Free-text ─────────────────────────────────────────────────────────────
    remarks: Mapped[str | None] = mapped_column(Text)

    # ── Audit ─────────────────────────────────────────────────────────────────
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    # ── Constraints ───────────────────────────────────────────────────────────
    __table_args__ = (
        UniqueConstraint(
            "symbol", "action_type", "ex_date",
            name="uq_corporate_actions_symbol_type_exdate",
        ),
        Index("ix_corporate_actions_ex_date", "ex_date"),
        Index("ix_corporate_actions_isin", "isin"),
    )

    def __repr__(self) -> str:
        return f"<CorporateAction {self.symbol} {self.action_type} ex={self.ex_date}>"
