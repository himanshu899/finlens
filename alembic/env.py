"""Alembic environment configuration.

Uses the synchronous SQLAlchemy engine from ``market_data.db.session`` and
applies TimescaleDB hypertable setup after each ``upgrade`` run.
"""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from market_data.config import get_settings
from market_data.db.hypertables import setup_hypertables
from market_data.models import Base

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

_settings = get_settings()
config.set_main_option("sqlalchemy.url", _settings.database_url)

target_metadata = Base.metadata


def run_migrations_offline() -> None:
    """Run migrations without a live DB connection (generates SQL script)."""
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations against a live DB, then create TimescaleDB hypertables."""
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            compare_type=True,
        )
        with context.begin_transaction():
            context.run_migrations()

        # After all DDL is applied, convert ohlcv_daily to a hypertable.
        setup_hypertables(connection)


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
