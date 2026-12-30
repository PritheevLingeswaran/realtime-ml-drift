from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

import structlog
from pydantic import ValidationError

from src.monitoring import metrics as m
from src.schemas.event_schema import BaseEvent


@dataclass
class KafkaConfig:
    enabled: bool
    bootstrap_servers: str
    topic: str
    group_id: str
    dlq_topic: str | None
    poll_timeout_ms: int
    commit_interval_ms: int = 1000
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    username: str | None = None
    password: str | None = None


class KafkaEventSource:
    """Kafka/Redpanda source with at-least-once delivery.

    An offset is committed only after its event was processed or sent to the dead letter topic.
    After a crash, events since the last commit are delivered again and dropped as duplicates.
    """

    def __init__(
        self,
        cfg: KafkaConfig,
        event_model: type[BaseEvent],
        *,
        consumer_factory: Callable[..., Any] | None = None,
        producer_factory: Callable[..., Any] | None = None,
    ) -> None:
        self.cfg = cfg
        self._event_model = event_model
        self._consumer_factory = consumer_factory
        self._producer_factory = producer_factory
        self._consumer: Any = None
        self._producer: Any = None
        self._pending: dict[Any, int] = {}
        # Keeps commits in order: a late, older commit would move the group backwards.
        self._commit_lock = asyncio.Lock()
        self._last_commit = time.monotonic()
        self._logger = structlog.get_logger()

    def _connection_args(self) -> dict[str, Any]:
        args: dict[str, Any] = {
            "bootstrap_servers": self.cfg.bootstrap_servers,
            "security_protocol": self.cfg.security_protocol,
        }
        if self.cfg.security_protocol in ("SSL", "SASL_SSL"):
            from aiokafka.helpers import create_ssl_context

            args["ssl_context"] = create_ssl_context()
        if self.cfg.security_protocol.startswith("SASL"):
            args["sasl_mechanism"] = self.cfg.sasl_mechanism or "PLAIN"
            args["sasl_plain_username"] = self.cfg.username
            args["sasl_plain_password"] = self.cfg.password
        return args

    def _build_consumer(self) -> Any:
        if self._consumer_factory is not None:
            return self._consumer_factory()
        from aiokafka import AIOKafkaConsumer

        return AIOKafkaConsumer(
            self.cfg.topic,
            group_id=self.cfg.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            **self._connection_args(),
        )

    def _build_producer(self) -> Any | None:
        if not self.cfg.dlq_topic:
            return None
        if self._producer_factory is not None:
            return self._producer_factory()
        from aiokafka import AIOKafkaProducer

        return AIOKafkaProducer(**self._connection_args())

    async def start(self) -> None:
        self._consumer = self._build_consumer()
        await self._consumer.start()
        self._producer = self._build_producer()
        if self._producer is not None:
            await self._producer.start()

    async def stop(self) -> None:
        """Commit finished work and disconnect."""
        consumer, producer = self._consumer, self._producer
        try:
            if consumer is not None:
                await self._flush_commits()
        finally:
            self._consumer = self._producer = None
            try:
                if consumer is not None:
                    await consumer.stop()
            finally:
                if producer is not None:
                    await producer.stop()

    async def stream(self) -> AsyncIterator[tuple[BaseEvent | None, Any]]:
        """Yield (event, record). event is None if the record was unreadable and dead-lettered.

        Unreadable records are still yielded, so that they are committed in order.
        """
        if self._consumer is None:
            await self.start()
        while True:
            batches = await self._consumer.getmany(timeout_ms=int(self.cfg.poll_timeout_ms))
            for records in batches.values():
                for rec in records:
                    yield await self._decode(rec), rec
            await self._commit_if_due()

    async def _decode(self, rec: Any) -> BaseEvent | None:
        try:
            # A record without a value (a Kafka tombstone) is not an event either.
            return self._event_model.model_validate_json(rec.value or b"")
        except ValidationError as ex:
            m.DESERIALIZE_ERRORS_TOTAL.labels(source="kafka").inc()
            await self.dead_letter(rec, f"unreadable: {type(ex).__name__}")
            return None

    async def dead_letter(self, rec: Any, reason: str) -> None:
        """Set a record aside. A failed send raises, so that the record is not committed."""
        where = {"topic": rec.topic, "partition": rec.partition, "offset": rec.offset}
        if self._producer is None or not self.cfg.dlq_topic:
            self._logger.error("event_discarded_no_dlq", reason=reason, **where)
            return
        from aiokafka.errors import MessageSizeTooLargeError

        headers = [
            ("reason", reason.encode()),
            ("source", f"{rec.topic}/{rec.partition}/{rec.offset}".encode()),
        ]
        # A record that can never be sent would block its partition forever, so an empty value is
        # sent as b"", and one that is too large is left out. "source" says where the original is.
        try:
            await self._producer.send_and_wait(
                self.cfg.dlq_topic, rec.value or b"", key=rec.key, headers=headers
            )
        except MessageSizeTooLargeError:
            headers.append(("value_too_large", b"true"))
            await self._producer.send_and_wait(self.cfg.dlq_topic, b"", headers=headers)
        m.DLQ_COUNT.inc()
        self._logger.warning("event_dead_lettered", reason=reason, **where)

    async def commit(self, rec: Any) -> None:
        """Mark a record as done. Commits are grouped, because one per event is slow."""
        from aiokafka import TopicPartition

        self._pending[TopicPartition(rec.topic, rec.partition)] = rec.offset + 1
        await self._commit_if_due()

    async def _commit_if_due(self) -> None:
        if (time.monotonic() - self._last_commit) * 1000.0 >= self.cfg.commit_interval_ms:
            await self._flush_commits()

    async def _flush_commits(self) -> None:
        async with self._commit_lock:
            self._last_commit = time.monotonic()
            if self._pending:
                await self._commit_pending()

    async def _commit_pending(self) -> None:
        from aiokafka.errors import KafkaError

        offsets, self._pending = self._pending, {}
        t0 = time.perf_counter()
        try:
            await self._consumer.commit(offsets)
        except KafkaError as ex:
            # Usually a rebalance: another consumer now owns the partition and will get these
            # events again. Deduplication makes that harmless, so keep going.
            m.ERRORS_TOTAL.labels(component="kafka_commit").inc()
            self._logger.warning("kafka_commit_failed", error=str(ex))
            return
        m.COMMIT_LATENCY_SECONDS.observe(time.perf_counter() - t0)
        assigned = self._consumer.assignment()
        for tp, offset in offsets.items():
            end = self._consumer.highwater(tp) if tp in assigned else None
            if end is not None:
                m.CONSUMER_LAG.labels(topic=tp.topic, partition=str(tp.partition)).set(
                    float(max(0, end - offset))
                )
