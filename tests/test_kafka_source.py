from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from aiokafka import ConsumerRecord, TopicPartition
from aiokafka.errors import CommitFailedError, MessageSizeTooLargeError

from src.schemas.event_schema import Event
from src.streaming.kafka_source import KafkaConfig, KafkaEventSource
from src.streaming.runner import build_state, process_source_with_backpressure

TP = TopicPartition("rtml.events", 0)


def _event_json(i: int, ts: float = 1.0) -> bytes:
    return (
        Event(
            event_id=f"e{i}", ts=ts, entity_id="acct_1", amount=10.0, merchant_id="m1",
            merchant_category="food", country="US", channel="web",
        )
        .model_dump_json()
        .encode()
    )


def _record(offset: int, value: bytes | None) -> ConsumerRecord:
    """The library's own record type, so that the test cannot rely on fields that do not exist."""
    return ConsumerRecord(
        topic=TP.topic, partition=TP.partition, offset=offset, timestamp=0, timestamp_type=0,
        key=None, value=value, checksum=None, serialized_key_size=0, serialized_value_size=0,
        headers=(),
    )


class _Consumer:
    def __init__(self, values: list[bytes | None], commit_error: Exception | None = None) -> None:
        self.records = [_record(i, v) for i, v in enumerate(values)]
        self.commit_error = commit_error
        self.committed: list[int] = []
        self.stopped = False

    async def start(self) -> None: ...

    async def stop(self) -> None:
        self.stopped = True

    async def getmany(self, timeout_ms: int) -> dict[TopicPartition, list[ConsumerRecord]]:
        if self.records:
            records, self.records = self.records, []
            return {TP: records}
        await asyncio.sleep(0.005)
        return {}

    async def commit(self, offsets: dict[TopicPartition, int]) -> None:
        if self.commit_error is not None:
            raise self.commit_error
        self.committed.append(offsets[TP])

    def assignment(self) -> set[TopicPartition]:
        return {TP}

    def highwater(self, tp: TopicPartition) -> int:
        return 100


class _Producer:
    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.sent: list[tuple[bytes | None, dict[str, bytes]]] = []

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def send_and_wait(
        self, topic: str, value: bytes | None, headers: list[Any], key: bytes | None = None
    ) -> None:
        if self.fail:
            raise ConnectionError("broker down")
        # The real producer has these two limits as well.
        assert value is not None or key is not None
        if len(value or b"") > 1_000_000:
            raise MessageSizeTooLargeError()
        self.sent.append((value, dict(headers)))


def _source(
    consumer: _Consumer, producer: _Producer | None = None, commit_interval_ms: int = 0
) -> KafkaEventSource:
    return KafkaEventSource(
        KafkaConfig(
            enabled=True, bootstrap_servers="unused", topic=TP.topic, group_id="g",
            dlq_topic="dlq" if producer else None, poll_timeout_ms=5,
            commit_interval_ms=commit_interval_ms,
        ),
        Event,
        consumer_factory=lambda: consumer,
        producer_factory=lambda: producer,
    )


def _state(tmp_path: Path) -> Any:
    cfg = tmp_path / "kafka.yaml"
    cfg.write_text("state: {restore_on_startup: false, snapshot: {enabled: false}}\n")
    return build_state(str(cfg))


async def _run_briefly(state: Any, source: KafkaEventSource, seconds: float = 0.2) -> None:
    task = asyncio.create_task(process_source_with_backpressure(state, source, is_kafka=True))
    await asyncio.wait({task}, timeout=seconds)
    if not task.done():
        task.cancel()
    await asyncio.gather(task, return_exceptions=False)


def _run(state: Any, source: KafkaEventSource) -> None:
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_run_briefly(state, source))


@pytest.mark.parametrize("micro_batch", [False, True])
def test_every_event_is_processed_and_committed(tmp_path: Path, micro_batch: bool) -> None:
    state = _state(tmp_path)
    state.config["streaming"]["micro_batch"] = {"enabled": micro_batch, "batch_size": 4, "flush_ms": 1}
    consumer = _Consumer([_event_json(i) for i in range(10)])
    _run(state, _source(consumer))
    assert state.runtime.processed_events_total == 10
    assert consumer.committed[-1] == 10
    assert consumer.committed == sorted(consumer.committed)
    assert consumer.stopped


def test_finished_work_is_committed_on_shutdown(tmp_path: Path) -> None:
    consumer = _Consumer([_event_json(i) for i in range(5)])
    _run(_state(tmp_path), _source(consumer, commit_interval_ms=60_000))
    assert consumer.committed == [5]


def test_bad_records_go_to_the_dead_letter_topic_and_do_not_block(tmp_path: Path) -> None:
    state, producer = _state(tmp_path), _Producer()
    milliseconds = 1.8e12  # A common mistake: this is far in the future when read as seconds.
    consumer = _Consumer([b"not json", _event_json(1), None, _event_json(3, ts=milliseconds)])
    _run(state, _source(consumer, producer))
    assert [h["reason"] for _, h in producer.sent] == [
        b"unreadable: ValidationError", b"unreadable: ValidationError", b"future_timestamp",
    ]
    assert state.runtime.processed_events_total == 1
    assert consumer.committed[-1] == 4


def test_oversized_record_does_not_block_the_partition(tmp_path: Path) -> None:
    state, producer = _state(tmp_path), _Producer()
    consumer = _Consumer([b"x" * 2_000_000, _event_json(1)])
    _run(state, _source(consumer, producer))
    value, headers = producer.sent[0]
    assert (value, headers["value_too_large"]) == (b"", b"true")
    assert headers["source"] == b"rtml.events/0/0"
    assert state.runtime.processed_events_total == 1
    assert consumer.committed[-1] == 2


def test_event_that_fails_processing_is_dead_lettered(tmp_path: Path) -> None:
    state, producer = _state(tmp_path), _Producer()

    def broken(_e: Event) -> dict[str, float]:
        raise RuntimeError("bug")

    state.featurizer.ingest_and_featurize = broken
    consumer = _Consumer([_event_json(0)])
    _run(state, _source(consumer, producer))
    assert producer.sent[0][1]["reason"] == b"processing_failed: RuntimeError"
    assert consumer.committed[-1] == 1


def test_record_is_not_committed_if_dead_lettering_fails(tmp_path: Path) -> None:
    consumer = _Consumer([b"not json"])
    source = _source(consumer, _Producer(fail=True))
    with pytest.raises(ExceptionGroup) as caught:
        asyncio.run(_run_briefly(_state(tmp_path), source))
    assert caught.group_contains(ConnectionError)
    assert consumer.committed == []


def test_failed_commit_does_not_stop_processing(tmp_path: Path) -> None:
    state = _state(tmp_path)
    consumer = _Consumer([_event_json(i) for i in range(5)], commit_error=CommitFailedError())
    _run(state, _source(consumer))
    assert state.runtime.processed_events_total == 5
