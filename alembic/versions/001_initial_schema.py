"""Initial schema: ohlcv_daily, symbol_master, corporate_actions.

Revision ID: 001
Revises: –
Create Date: 2024-01-01 00:00:00.000000
"""

from __future__ import annotations

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers
revision: str = "001"
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # ── symbol_master ────────────────────────────────────────────────────────
    op.create_table(
        "symbol_master",
        sa.Column("symbol", sa.String(20), primary_key=True),
        sa.Column("isin", sa.String(12), nullable=True),
        sa.Column("company_name", sa.String(200), nullable=True),
        sa.Column("series", sa.String(10), nullable=True),
        sa.Column("industry", sa.String(100), nullable=True),
        sa.Column("macro_sector", sa.String(100), nullable=True),
        sa.Column("sector", sa.String(100), nullable=True),
        sa.Column("basic_industry", sa.String(100), nullable=True),
        sa.Column("date_of_listing", sa.Date(), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("delisting_date", sa.Date(), nullable=True),
        sa.Column("in_nifty50", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("in_nifty100", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("in_nifty500", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("symbol", name="pk_symbol_master"),
    )
    op.create_index("ix_symbol_master_isin", "symbol_master", ["isin"])
    op.create_index("ix_symbol_master_company_name", "symbol_master", ["company_name"])

    # ── ohlcv_daily ──────────────────────────────────────────────────────────
    op.create_table(
        "ohlcv_daily",
        sa.Column("symbol", sa.String(20), nullable=False),
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("open", sa.Numeric(18, 4), nullable=False),
        sa.Column("high", sa.Numeric(18, 4), nullable=False),
        sa.Column("low", sa.Numeric(18, 4), nullable=False),
        sa.Column("close", sa.Numeric(18, 4), nullable=False),
        sa.Column("prev_close", sa.Numeric(18, 4), nullable=True),
        sa.Column("volume", sa.BigInteger(), nullable=False),
        sa.Column("traded_value", sa.Numeric(24, 4), nullable=True),
        sa.Column("series", sa.String(10), nullable=True),
        sa.Column("isin", sa.String(12), nullable=True),
        sa.Column("number_of_trades", sa.BigInteger(), nullable=True),
        sa.Column("deliverable_volume", sa.BigInteger(), nullable=True),
        sa.Column("delivery_pct", sa.Numeric(6, 2), nullable=True),
        sa.Column(
            "ingested_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("symbol", "trade_date", name="pk_ohlcv_daily"),
        sa.UniqueConstraint(
            "symbol", "trade_date", name="uq_ohlcv_daily_symbol_trade_date"
        ),
    )
    op.create_index("ix_ohlcv_daily_trade_date", "ohlcv_daily", ["trade_date"])
    op.create_index("ix_ohlcv_daily_isin", "ohlcv_daily", ["isin"])

    # ── corporate_actions ────────────────────────────────────────────────────
    corporate_action_type = postgresql.ENUM(
        "DIVIDEND", "BONUS", "SPLIT", "RIGHTS",
        "MERGER", "DEMERGER", "NAME_CHANGE", "OTHER",
        name="corporate_action_type",
    )
    corporate_action_type.create(op.get_bind(), checkfirst=True)

    op.create_table(
        "corporate_actions",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("symbol", sa.String(20), nullable=False),
        sa.Column("isin", sa.String(12), nullable=True),
        sa.Column("series", sa.String(10), nullable=True),
        sa.Column(
            "action_type",
            sa.Enum(
                "DIVIDEND", "BONUS", "SPLIT", "RIGHTS",
                "MERGER", "DEMERGER", "NAME_CHANGE", "OTHER",
                name="corporate_action_type",
            ),
            nullable=False,
        ),
        sa.Column("ex_date", sa.Date(), nullable=False),
        sa.Column("record_date", sa.Date(), nullable=True),
        sa.Column("payment_date", sa.Date(), nullable=True),
        sa.Column("ratio_numerator", sa.Numeric(18, 6), nullable=True),
        sa.Column("ratio_denominator", sa.Numeric(18, 6), nullable=True),
        sa.Column("dividend_amount", sa.Numeric(18, 4), nullable=True),
        sa.Column("remarks", sa.Text(), nullable=True),
        sa.Column(
            "ingested_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name="pk_corporate_actions"),
        sa.UniqueConstraint(
            "symbol", "action_type", "ex_date",
            name="uq_corporate_actions_symbol_type_exdate",
        ),
    )
    op.create_index("ix_corporate_actions_symbol", "corporate_actions", ["symbol"])
    op.create_index("ix_corporate_actions_ex_date", "corporate_actions", ["ex_date"])
    op.create_index("ix_corporate_actions_isin", "corporate_actions", ["isin"])


def downgrade() -> None:
    op.drop_table("corporate_actions")
    op.execute("DROP TYPE IF EXISTS corporate_action_type")
    op.drop_table("ohlcv_daily")
    op.drop_table("symbol_master")
