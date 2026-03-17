"""FinLens Market Data Service – configuration via environment variables."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    # ── Database ──────────────────────────────────────────────────────────────
    database_url: str = Field(
        default="postgresql+psycopg2://finlens:finlens@localhost:5432/finlens",
        description="Sync SQLAlchemy connection string (psycopg2)",
    )
    async_database_url: str = Field(
        default="postgresql+asyncpg://finlens:finlens@localhost:5432/finlens",
        description="Async SQLAlchemy connection string (asyncpg)",
    )
    db_pool_size: int = 10
    db_max_overflow: int = 20

    # ── Kafka ─────────────────────────────────────────────────────────────────
    kafka_bootstrap_servers: str = Field(
        default="localhost:9092",
        description="Comma-separated Kafka bootstrap servers",
    )
    kafka_ohlcv_topic: str = "market.nse.ohlcv"
    kafka_symbol_topic: str = "market.nse.symbol_master"
    kafka_corporate_actions_topic: str = "market.nse.corporate_actions"
    kafka_producer_acks: str = "all"
    kafka_producer_retries: int = 3
    kafka_producer_linger_ms: int = 5

    # ── NSE REST ──────────────────────────────────────────────────────────────
    nse_base_url: str = "https://www.nseindia.com"
    nse_api_base_url: str = "https://www.nseindia.com/api"
    nse_request_timeout: int = 30
    nse_max_retries: int = 3
    nse_retry_backoff: float = 1.5
    nse_rate_limit_rps: float = 2.0  # requests per second

    # ── Scheduler ─────────────────────────────────────────────────────────────
    eod_ingestion_cron: str = "30 18 * * 1-5"  # Mon–Fri 18:30 IST
    symbol_sync_cron: str = "0 8 * * 1-5"      # Mon–Fri 08:00 IST
    corporate_actions_cron: str = "0 9 * * 1-5"  # Mon–Fri 09:00 IST

    # ── Application ───────────────────────────────────────────────────────────
    app_env: str = "development"
    log_level: str = "INFO"
    api_prefix: str = "/api/v1"

    @field_validator("kafka_bootstrap_servers")
    @classmethod
    def validate_kafka_servers(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("kafka_bootstrap_servers must not be empty")
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
