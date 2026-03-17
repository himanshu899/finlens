"""Kafka producers for FinLens market data topics.

Three producers are provided:
* ``OHLCVProducer``            – publishes to ``market.nse.ohlcv``
* ``SymbolProducer``           – publishes to ``market.nse.symbol_master``
* ``CorporateActionsProducer`` – publishes to ``market.nse.corporate_actions``

All producers share a single underlying ``confluent_kafka.Producer`` instance
that is configured via ``Settings`` and supports:
* Idempotent delivery (``enable.idempotence=true``)
* Retries with configurable backoff
* Delivery report callbacks for monitoring
* Graceful flush on close
"""

from __future__ import annotations

import logging
from typing import Any

from market_data.config import Settings, get_settings
from market_data.kafka_producers.schemas import (
    CorporateActionEvent,
    OHLCVEvent,
    SymbolMasterEvent,
    corporate_action_event_from_record,
    ohlcv_event_from_record,
    symbol_event_from_record,
)

logger = logging.getLogger(__name__)


def _delivery_report(err: Any, msg: Any) -> None:  # noqa: ANN401
    """Confluent Kafka delivery callback."""
    if err is not None:
        logger.error(
            "Kafka delivery failed: topic=%s partition=%s offset=%s error=%s",
            msg.topic(), msg.partition(), msg.offset(), err,
        )
    else:
        logger.debug(
            "Kafka delivery OK: topic=%s partition=%s offset=%s",
            msg.topic(), msg.partition(), msg.offset(),
        )


class _BaseProducer:
    """Shared Kafka producer wrapper."""

    def __init__(self, topic: str, settings: Settings | None = None) -> None:
        self._topic = topic
        self._settings = settings or get_settings()
        self._producer = self._build_producer()

    def _build_producer(self) -> Any:
        try:
            from confluent_kafka import Producer  # type: ignore[import-untyped]

            conf = {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                "acks": self._settings.kafka_producer_acks,
                "retries": self._settings.kafka_producer_retries,
                "linger.ms": self._settings.kafka_producer_linger_ms,
                "enable.idempotence": True,
                "compression.type": "snappy",
                "delivery.timeout.ms": 30000,
                "client.id": f"finlens-market-data-{self._topic}",
            }
            return Producer(conf)
        except ImportError:
            logger.warning(
                "confluent-kafka not available – Kafka publishing disabled for topic %s",
                self._topic,
            )
            return None

    def _produce(self, key: bytes, value: bytes) -> None:
        if self._producer is None:
            return
        try:
            self._producer.produce(
                topic=self._topic,
                key=key,
                value=value,
                on_delivery=_delivery_report,
            )
            # Poll to trigger delivery callbacks without blocking.
            self._producer.poll(0)
        except Exception as exc:  # noqa: BLE001
            logger.error("Kafka produce error on topic %s: %s", self._topic, exc)

    def flush(self, timeout: float = 10.0) -> None:
        """Flush all buffered messages.  Call before shutdown."""
        if self._producer is not None:
            remaining = self._producer.flush(timeout=timeout)
            if remaining > 0:
                logger.warning(
                    "Kafka flush: %d messages still in queue after %.1fs on topic %s",
                    remaining, timeout, self._topic,
                )

    def close(self) -> None:
        self.flush()


class OHLCVProducer(_BaseProducer):
    """Publishes OHLCV bars to ``market.nse.ohlcv``."""

    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        super().__init__(s.kafka_ohlcv_topic, settings=s)

    def publish(self, event: OHLCVEvent) -> None:
        self._produce(event.key, event.to_bytes())

    async def publish_batch(self, records: list[dict[str, Any]]) -> int:
        """Convert DB record dicts to events and publish to Kafka.

        Returns the number of messages enqueued (not necessarily delivered –
        delivery is confirmed asynchronously via the delivery callback).
        """
        count = 0
        for record in records:
            try:
                event = ohlcv_event_from_record(record)
                self.publish(event)
                count += 1
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not build OHLCVEvent from record: %s – %s", record, exc)
        self.flush()
        return count


class SymbolProducer(_BaseProducer):
    """Publishes symbol master changes to ``market.nse.symbol_master``."""

    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        super().__init__(s.kafka_symbol_topic, settings=s)

    def publish(self, event: SymbolMasterEvent) -> None:
        self._produce(event.key, event.to_bytes())

    async def publish_batch(self, records: list[dict[str, Any]]) -> int:
        count = 0
        for record in records:
            try:
                event = symbol_event_from_record(record)
                self.publish(event)
                count += 1
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not build SymbolMasterEvent: %s – %s", record, exc)
        self.flush()
        return count


class CorporateActionsProducer(_BaseProducer):
    """Publishes corporate actions to ``market.nse.corporate_actions``."""

    def __init__(self, settings: Settings | None = None) -> None:
        s = settings or get_settings()
        super().__init__(s.kafka_corporate_actions_topic, settings=s)

    def publish(self, event: CorporateActionEvent) -> None:
        self._produce(event.key, event.to_bytes())

    async def publish_batch(self, records: list[dict[str, Any]]) -> int:
        count = 0
        for record in records:
            try:
                event = corporate_action_event_from_record(record)
                self.publish(event)
                count += 1
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not build CorporateActionEvent: %s – %s", record, exc)
        self.flush()
        return count
