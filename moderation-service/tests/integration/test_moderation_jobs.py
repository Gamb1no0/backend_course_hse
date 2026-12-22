import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import asyncpg
import httpx
import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from prometheus_client import REGISTRY

from jobs import moderation_monitor as monitor
from main import app
from models.events import DLQ_TOPIC, REQUESTS_TOPIC, ModerationEvent
from models.schemas import ItemCreate, UserCreate
from repositories.advertisements import ItemsRepository
from repositories.users import UsersRepository
from services import model as service
from workers import moderation_worker as worker
from workers.outbox_relay import measure_outbox, publish_batch

pytestmark = pytest.mark.integration


@pytest.fixture
async def task(moderation, item):
    return await moderation.create_task(item.id)


@pytest.fixture
async def message(connection, task, item):
    value = await connection.fetchval("SELECT payload FROM outbox WHERE key = $1", str(item.id))
    return SimpleNamespace(
        topic=REQUESTS_TOPIC,
        key=str(item.id).encode(),
        value=value.encode(),
        partition=1,
        offset=3,
    )


@pytest.fixture
def pool(connection):
    pool = Mock(spec=asyncpg.Pool)
    pool.acquire = AsyncMock(return_value=connection)
    pool.release = AsyncMock()
    return pool


@pytest.fixture
def producer():
    return AsyncMock()


@pytest.fixture
def consumer():
    return AsyncMock()


@pytest.fixture
def sleep(monkeypatch):
    sleeper = AsyncMock()
    monkeypatch.setattr(worker, "asyncio", SimpleNamespace(sleep=sleeper))
    return sleeper


async def test_accept_task(api, connection, item, monkeypatch):
    prediction = AsyncMock()
    monkeypatch.setattr(service, "simple_predict", prediction)
    response = await api.post(
        "/async_predict", json={"item_id": item.id}, headers={"X-Request-ID": "demo-42"}
    )
    assert response.status_code == 202
    task_id = response.json()["task_id"]
    assert response.json() == {"task_id": task_id, "status": "pending"}
    row = await connection.fetchrow("SELECT * FROM outbox")
    event = ModerationEvent.model_validate_json(row["payload"])
    assert row["trace_id"] == response.headers["X-Request-ID"] == "demo-42"
    assert row["topic"] == REQUESTS_TOPIC
    assert row["key"] == str(item.id)
    assert row["published_at"] is None
    assert (event.event_id, event.task_id, event.item_id, event.created_at) == (
        row["event_id"],
        task_id,
        item.id,
        row["created_at"],
    )
    assert (
        await connection.fetchval("SELECT item_id FROM moderation_results WHERE id = $1", task_id) == item.id
    )
    prediction.assert_not_awaited()


async def test_missing_item_creates_nothing(api, connection):
    response = await api.post("/async_predict", json={"item_id": 2_147_483_647})
    assert response.status_code == 404
    assert await connection.fetchval("SELECT count(*) FROM moderation_results") == 0
    assert await connection.fetchval("SELECT count(*) FROM outbox") == 0


@pytest.mark.parametrize(
    "status,is_violation,error",
    [("pending", None, None), ("completed", True, None), ("failed", None, "failed to predict")],
)
async def test_get_result(api, connection, task, status, is_violation, error):
    if status != "pending":
        await connection.execute(
            """
            UPDATE moderation_results SET status = $2, is_violation = $3,
                error_message = $4, processed_at = now() WHERE id = $1
            """,
            task,
            status,
            is_violation,
            error,
        )
    response = await api.get(f"/moderation_result/{task}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": task,
        "status": status,
        "is_violation": is_violation,
        "error_message": error,
    }


async def test_get_missing_result(api):
    response = await api.get("/moderation_result/2147483647")
    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}


async def test_failed_outbox_insert_rolls_back_task(database_url, monkeypatch):
    # Use the real application pool so a test transaction cannot hide a partial commit.
    monkeypatch.setenv("DATABASE_URL", database_url)
    async with app.router.lifespan_context(app):
        pool = app.state.pool
        seller = await UsersRepository(pool).create(UserCreate(first_name="Test", last_name="Seller"))
        item = await ItemsRepository(pool).create(
            ItemCreate(seller_id=seller.id, name="Test item", description="", category=7),
        )
        await pool.execute("ALTER TABLE outbox ADD CONSTRAINT reject_event CHECK (false) NOT VALID")
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
                base_url="http://test",
            ) as client:
                response = await client.post("/async_predict", json={"item_id": item.id})
            assert response.status_code == 500
            assert not await pool.fetchval(
                "SELECT EXISTS(SELECT 1 FROM moderation_results WHERE item_id = $1)", item.id
            )
        finally:
            await pool.execute("ALTER TABLE outbox DROP CONSTRAINT reject_event")
            await pool.execute("DELETE FROM outbox WHERE key = $1", str(item.id))
            await pool.execute("DELETE FROM moderation_results WHERE item_id = $1", item.id)
            await pool.execute("DELETE FROM advertisements WHERE id = $1", item.id)
            await pool.execute("DELETE FROM users WHERE id = $1", seller.id)


async def test_relay_publishes_only_unpublished_events(connection, moderation, task, item, producer):
    await connection.execute("UPDATE outbox SET trace_id = 'relay-42'")
    sent_task = await moderation.create_task(item.id)
    await connection.execute(
        "UPDATE outbox SET published_at = now() WHERE (payload->>'task_id')::integer = $1",
        sent_task,
    )
    assert await publish_batch(connection, producer) == 1
    args, kwargs = producer.send_and_wait.call_args
    assert args == (REQUESTS_TOPIC,)
    assert kwargs["key"] == str(item.id).encode()
    assert dict(kwargs["headers"])["trace_id"] == b"relay-42"
    assert json.loads(kwargs["value"])["task_id"] == task
    assert await connection.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
    assert await publish_batch(connection, producer) == 0
    assert producer.send_and_wait.await_count == 1


async def test_relay_keeps_event_when_kafka_fails(connection, task, producer):
    producer.send_and_wait.side_effect = KafkaConnectionError("offline")
    with pytest.raises(KafkaConnectionError):
        await publish_batch(connection, producer)
    assert await connection.fetchval("SELECT published_at FROM outbox") is None
    producer.send_and_wait.side_effect = None
    assert await publish_batch(connection, producer) == 1


@pytest.mark.parametrize("images", [0, 1])
async def test_worker_skips_duplicate(
    connection,
    pool,
    message,
    task,
    item,
    moderation,
    producer,
    consumer,
    monkeypatch,
    images,
):
    await connection.execute("UPDATE advertisements SET images_qty = $1 WHERE id = $2", images, item.id)
    prediction = AsyncMock(wraps=service.simple_predict)
    monkeypatch.setattr(service, "simple_predict", prediction)
    before = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    completed = REGISTRY.get_sample_value("moderation_messages_total", {"status": "completed"})
    duplicate = REGISTRY.get_sample_value("moderation_messages_total", {"status": "duplicate"})
    await worker.handle_message(pool, producer, consumer, message)
    await worker.handle_message(pool, producer, consumer, message)
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - before == 1
    assert REGISTRY.get_sample_value("moderation_messages_total", {"status": "completed"}) - completed == 1
    assert REGISTRY.get_sample_value("moderation_messages_total", {"status": "duplicate"}) - duplicate == 1
    result = await moderation.get_result(task)
    assert result.status == "completed"
    assert result.is_violation is (images == 0)
    assert prediction.await_count == 1
    assert await connection.fetchval("SELECT count(*) FROM processed_events") == 1
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with(
        {TopicPartition(REQUESTS_TOPIC, message.partition): message.offset + 1}
    )
    producer.send_and_wait.assert_not_awaited()


async def test_worker_acknowledges_message_for_closed_item(
    moderation,
    pool,
    item,
    message,
    task,
    producer,
    consumer,
    model_sleep,
):
    assert await moderation.close_item(item.id) is True
    await worker.handle_message(pool, producer, consumer, message)

    assert await moderation.get_result(task) is None
    producer.send_and_wait.assert_not_awaited()
    model_sleep.assert_not_awaited()
    consumer.commit.assert_awaited_once()


async def test_worker_succeeds_after_two_temporary_errors(
    pool,
    message,
    task,
    moderation,
    producer,
    consumer,
    sleep,
    monkeypatch,
):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    prediction = AsyncMock(side_effect=[service.ModelTimeout("timeout"), TimeoutError(), False])
    monkeypatch.setattr(service, "simple_predict", prediction)
    await worker.handle_message(pool, producer, consumer, message)
    result = await moderation.get_result(task)
    assert result.status == "completed"
    assert result.is_violation is True
    assert prediction.await_count == 3
    assert sleep.await_count == 2
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 2
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()


@pytest.mark.parametrize("temporary", [False, True])
async def test_worker_sends_failure_to_dlq(
    connection,
    pool,
    message,
    item,
    task,
    moderation,
    producer,
    consumer,
    sleep,
    monkeypatch,
    temporary,
):
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    dlq_count = REGISTRY.get_sample_value("moderation_dlq_total")
    failures = REGISTRY.get_sample_value("moderation_messages_total", {"status": "failed"})
    message.headers = [("trace_id", b"failure-42")]
    if temporary:
        prediction = AsyncMock(side_effect=TimeoutError("model timed out"))
        error_type, attempts = "TemporaryModerationError", 3
    else:
        await connection.execute("DELETE FROM advertisements WHERE id = $1", item.id)
        prediction = AsyncMock(wraps=service.simple_predict)
        error_type, attempts = "PermanentModerationError", 1
    monkeypatch.setattr(service, "simple_predict", prediction)

    async def verify_before_commit(_offsets):
        producer.send_and_wait.assert_awaited_once()
        assert (await moderation.get_result(task)).status == "failed"

    consumer.commit.side_effect = verify_before_commit
    await worker.handle_message(pool, producer, consumer, message)
    assert prediction.await_count == attempts
    assert sleep.await_count == attempts - 1
    args, kwargs = producer.send_and_wait.call_args
    assert args == (DLQ_TOPIC,)
    assert dict(kwargs["headers"])["trace_id"] == b"failure-42"
    assert kwargs["key"] == message.key
    dlq = json.loads(kwargs["value"])
    assert dlq["original_message"] == json.loads(message.value)
    assert (dlq["topic"], dlq["partition"], dlq["offset"]) == (
        message.topic,
        message.partition,
        message.offset,
    )
    assert dlq["error_type"] == error_type
    assert dlq["attempts"] == attempts
    assert dlq["failed_at"]
    assert (await moderation.get_result(task)).error_message == dlq["error_message"]

    # A redelivery after the DLQ and DB commits needs only an offset commit.
    await worker.handle_message(pool, producer, consumer, message)
    assert prediction.await_count == attempts
    producer.send_and_wait.assert_awaited_once()
    assert consumer.commit.await_count == 2
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq_count == 1
    assert REGISTRY.get_sample_value("moderation_messages_total", {"status": "failed"}) - failures == 1


async def test_worker_keeps_offset_when_dlq_is_unavailable(
    connection,
    pool,
    message,
    item,
    task,
    moderation,
    producer,
    consumer,
):
    await connection.execute("DELETE FROM advertisements WHERE id = $1", item.id)
    producer.send_and_wait.side_effect = KafkaConnectionError("offline")
    with pytest.raises(KafkaConnectionError):
        await worker.handle_message(pool, producer, consumer, message)
    consumer.commit.assert_not_awaited()
    assert (await moderation.get_result(task)).status == "pending"
    assert await connection.fetchval("SELECT count(*) FROM processed_events") == 0


async def test_worker_sends_invalid_event_to_dlq(pool, message, producer, consumer, sleep):
    message.value = b"\xff"
    await worker.handle_message(pool, producer, consumer, message)
    dlq = json.loads(producer.send_and_wait.call_args.kwargs["value"])
    assert dlq["error_type"] == "PermanentModerationError"
    assert dlq["attempts"] == 1
    assert dlq["original_encoding"] == "base64"
    assert dlq["original_message"] == "/w=="
    sleep.assert_not_awaited()
    consumer.commit.assert_awaited_once()


async def test_monitor_reports_backlog(connection, pool, moderation, task, item, monkeypatch):
    failed_task = await moderation.create_task(item.id)
    await connection.execute(
        """
        UPDATE moderation_results SET created_at = now() - interval '11 minutes' WHERE id = $1;
        """,
        task,
    )
    await connection.execute(
        """
        UPDATE moderation_results SET status = 'failed', processed_at = now(), error_message = 'test'
        WHERE id = $1
        """,
        failed_task,
    )
    await connection.execute("UPDATE outbox SET created_at = now() - interval '2 minutes'")
    monkeypatch.setattr(monitor, "create_pool", AsyncMock(return_value=pool))
    assert await monitor.collect_metrics() == {
        "pending_count": 1,
        "oldest_pending_age_seconds": 660.0,
        "unpublished_count": 2,
        "oldest_unpublished_age_seconds": 120.0,
        "failed_last_hour": 1,
        "alert": True,
    }


async def test_outbox_metrics_reset_after_publication(connection, task, producer):
    await connection.execute("UPDATE outbox SET created_at = now() - interval '90 seconds'")
    await measure_outbox(connection)
    size = REGISTRY.get_sample_value("outbox_unpublished")
    age = REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds")
    await publish_batch(connection, producer)
    await measure_outbox(connection)
    assert size - REGISTRY.get_sample_value("outbox_unpublished") == 1
    assert age - REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") == 90


async def test_worker_releases_pool_before_inference(pool, message, producer, consumer, monkeypatch):
    async def infer(*_):
        assert pool.acquire.await_count == pool.release.await_count
        return True

    model = AsyncMock(side_effect=infer)
    monkeypatch.setattr(service, "run_model", model)
    await worker.handle_message(pool, producer, consumer, message)
    model.assert_awaited_once()
    producer.send_and_wait.assert_not_awaited()
    assert pool.acquire.await_count == pool.release.await_count


async def test_worker_times_out_then_recovers(pool, message, producer, consumer, sleep, monkeypatch):
    import asyncio

    async def delayed_once(_seconds):
        if not sleep.await_count:
            await asyncio.sleep(0.05)

    monkeypatch.setattr(service, "sleep", delayed_once)
    monkeypatch.setattr(service, "MODEL_TIMEOUT_S", 0.005)
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    timeouts = REGISTRY.get_sample_value("model_predictions_total", {"result": "timeout"})
    await worker.handle_message(pool, producer, consumer, message)
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == 1
    assert REGISTRY.get_sample_value("model_predictions_total", {"result": "timeout"}) - timeouts == 1
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()
