"""TimescaleDB hypertable creation helpers.

TimescaleDB hypertables cannot be expressed purely in Alembic DDL because they
require calling ``create_hypertable()`` after the plain table exists.  This
module exposes helpers that are called once (idempotently) at startup or from
the Alembic ``env.py`` post-migrate hook.
"""

from __future__ import annotations

import logging

from sqlalchemy import text
from sqlalchemy.engine import Connection

logger = logging.getLogger(__name__)

# Chunk interval: 1 month of trade dates per chunk.
_OHLCV_CHUNK_INTERVAL = "1 month"


def create_ohlcv_hypertable(conn: Connection) -> None:
    """Convert ``ohlcv_daily`` into a TimescaleDB hypertable.

    The call is idempotent: if the hypertable already exists the function
    logs and returns without raising.

    Args:
        conn: An open SQLAlchemy ``Connection`` (sync).
    """
    try:
        conn.execute(
            text(
                "SELECT create_hypertable("
                "  'ohlcv_daily',"
                "  'trade_date',"
                "  chunk_time_interval => INTERVAL :interval,"
                "  if_not_exists => TRUE"
                ");"
            ),
            {"interval": _OHLCV_CHUNK_INTERVAL},
        )
        logger.info("TimescaleDB hypertable 'ohlcv_daily' ensured (chunk=%s)", _OHLCV_CHUNK_INTERVAL)
    except Exception as exc:  # noqa: BLE001
        # TimescaleDB extension may not be installed in test environments –
        # log a warning rather than crashing.
        logger.warning("Could not create hypertable for ohlcv_daily: %s", exc)


def enable_compression(conn: Connection) -> None:
    """Enable TimescaleDB columnar compression on ``ohlcv_daily``.

    Compresses chunks older than 7 days.  No-op if already enabled.
    """
    try:
        conn.execute(
            text(
                "ALTER TABLE ohlcv_daily SET ("
                "  timescaledb.compress,"
                "  timescaledb.compress_orderby = 'trade_date DESC',"
                "  timescaledb.compress_segmentby = 'symbol'"
                ");"
            )
        )
        conn.execute(
            text(
                "SELECT add_compression_policy("
                "  'ohlcv_daily',"
                "  INTERVAL '7 days',"
                "  if_not_exists => TRUE"
                ");"
            )
        )
        logger.info("TimescaleDB compression policy enabled on 'ohlcv_daily'")
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not enable compression on ohlcv_daily: %s", exc)


def setup_hypertables(conn: Connection) -> None:
    """Run all hypertable + compression setup in a single connection.

    Intended to be called after Alembic ``upgrade head`` completes.
    """
    create_ohlcv_hypertable(conn)
    enable_compression(conn)
