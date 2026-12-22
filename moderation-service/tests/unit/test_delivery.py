import json
from contextlib import nullcontext
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import asyncpg
import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError

from models.events import DLQ_TOPIC, REQUESTS_TOPIC, ModerationEvent
from observability.tracing import trace_id
from workers import moderation_worker as worker
from workers.outbox_relay import publish_batch


@pytest.fixture
def message():
    event = ModerationEvent(event_id=uuid4(), item_id=8, task_id=4, created_at=datetime.now(timezone.utc))
    return SimpleNamespace(
        topic=REQUESTS_TOPIC,
        partition=1,
        offset=9,
        key=b"8",
        value=event.model_dump_json().encode(),
        headers=[("trace_id", b"delivery-42")],
    )


@pytest.fixture
def connection():
    db = Mock(spec=asyncpg.Connection)
    db.transaction.return_value = nullcontext()
    return db


async def test_retry_uses_backoff_and_stops_after_success(monkeypatch, message):
    event = ModerationEvent.model_validate_json(message.value)
    attempt = AsyncMock(
        side_effect=[worker.TemporaryModerationError(), worker.TemporaryModerationError(), None]
    )
    sleeper = AsyncMock()
    monkeypatch.setattr(worker, "process_event", attempt)
    monkeypatch.setattr(worker, "asyncio", SimpleNamespace(sleep=sleeper))
    monkeypatch.setattr(worker.random, "uniform", lambda *_: 0.125)
    assert await worker.handle_with_retry(Mock(), event) == (None, 3)
    assert sleeper.await_args_list == [call(0.625), call(1.125)]


@pytest.mark.parametrize("offline", [True, False])
async def test_exhausted_retries_require_acknowledged_dlq_before_commit(
    monkeypatch,
    message,
    connection,
    offline,
):
    producer, consumer = AsyncMock(), AsyncMock()
    attempt = AsyncMock(side_effect=worker.TemporaryModerationError("timeout"))
    monkeypatch.setattr(worker, "process_event", attempt)
    monkeypatch.setattr(worker, "asyncio", SimpleNamespace(sleep=AsyncMock()))
    connection.fetchval.side_effect = [uuid4(), 0.2]
    if offline:
        producer.send_and_wait.side_effect = KafkaConnectionError()
        with pytest.raises(KafkaConnectionError):
            await worker.handle_message(connection, producer, consumer, message)
        consumer.commit.assert_not_awaited()
    else:
        await worker.handle_message(connection, producer, consumer, message)
        consumer.commit.assert_awaited_once_with({TopicPartition(REQUESTS_TOPIC, 1): 10})
    assert attempt.await_count == 3
    args, kwargs = producer.send_and_wait.await_args
    assert args == (DLQ_TOPIC,)
    assert kwargs["headers"] == message.headers
    assert json.loads(kwargs["value"])["attempts"] == 3
    assert trace_id.get() == "-"


async def test_malformed_event_cannot_mark_an_unrelated_task_failed(message, connection):
    message.value = b'{"task_id":4,"item_id":8}'
    producer, consumer = AsyncMock(), AsyncMock()
    await worker.handle_message(connection, producer, consumer, message)
    connection.fetchval.assert_not_awaited()
    assert json.loads(producer.send_and_wait.await_args.kwargs["value"])["attempts"] == 1
    consumer.commit.assert_awaited_once()


@pytest.mark.parametrize("offline", [True, False])
async def test_relay_marks_published_only_after_ack(connection, message, offline):
    producer = AsyncMock()
    event_id = uuid4()
    connection.fetch.return_value = [
        dict(
            event_id=event_id,
            topic=message.topic,
            key="8",
            payload=message.value.decode(),
            trace_id="delivery-42",
        )
    ]
    if offline:
        producer.send_and_wait.side_effect = KafkaConnectionError()
        with pytest.raises(KafkaConnectionError):
            await publish_batch(connection, producer)
        connection.execute.assert_not_awaited()
    else:
        assert await publish_batch(connection, producer) == 1
        assert connection.execute.await_args.args[1] == event_id
    assert producer.send_and_wait.await_args.kwargs["headers"] == message.headers
    assert trace_id.get() == "-"
