import asyncio
import json
import logging
import random
import signal
import os
from base64 import b64encode
from contextlib import AsyncExitStack
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from pydantic import TypeAdapter, ValidationError

from prometheus_client import start_http_server

import metrics
import service
from connections import acquire
from tracing import configure_logging, trace, trace_id
from database import TRANSIENT_DATABASE_ERRORS, create_pool
from jobs.kafka import bootstrap_servers, create_producer
from moderation import DLQ_TOPIC, REQUESTS_TOPIC, ModerationEvent
from repository import ItemsRepository
from schemas import PositiveId

logger = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_MAX = 8.0
BACKOFF_JITTER = 0.25
id_adapter = TypeAdapter(PositiveId)


class TemporaryModerationError(Exception):
    """The same message may succeed on another attempt."""


class PermanentModerationError(Exception):
    """The message cannot be processed."""


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE * 2 ** attempt, BACKOFF_MAX) + random.uniform(0, BACKOFF_JITTER)


async def claim_event(connection: asyncpg.Connection, event_id: UUID) -> bool:
    claimed = await connection.fetchval(
        """
        INSERT INTO processed_events (event_id)
        VALUES ($1) ON CONFLICT DO NOTHING RETURNING event_id
        """,
        event_id,
    )
    if claimed is None:
        logger.info("Skipping duplicate moderation event %s", event_id)
    return claimed is not None


async def process_event(pool: asyncpg.Pool, event: ModerationEvent) -> None:
    try:
        # A cheap pre-check avoids inference on redelivery. A concurrent worker
        # can still win the race, so claim_event below remains authoritative.
        async with acquire(pool) as connection:
            skip = await connection.fetchval(
                """
                SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)
                    OR EXISTS(SELECT 1 FROM items WHERE id = $2 AND is_closed)
                """,
                event.event_id, event.item_id,
            )
        if skip:
            metrics.messages.labels("duplicate").inc()
            return

        try:
            passed = await service.simple_predict(event.item_id, ItemsRepository(pool))
        except service.ItemNotFoundError:
            async with acquire(pool) as connection:
                if await connection.fetchval("SELECT is_closed FROM items WHERE id = $1", event.item_id):
                    metrics.messages.labels("duplicate").inc()
                    return
            raise

        async with acquire(pool) as connection, connection.transaction():
            if not await claim_event(connection, event.event_id):
                metrics.messages.labels("duplicate").inc()
                return
            # Close can commit while the model runs. Lock item before result.
            if await connection.fetchval("SELECT is_closed FROM items WHERE id = $1 FOR SHARE", event.item_id):
                metrics.messages.labels("duplicate").inc()
                return
            status = await connection.fetchval(
                "SELECT status FROM moderation_results WHERE id = $1 AND item_id = $2 FOR UPDATE",
                event.task_id, event.item_id,
            )
            if status is None:
                raise PermanentModerationError(f"Unknown task or item mismatch for task {event.task_id}")
            if status != "pending":
                metrics.messages.labels("duplicate").inc()
                return
            latency = await connection.fetchval(
                """
                UPDATE moderation_results
                SET status = 'completed', is_violation = $2, processed_at = clock_timestamp()
                WHERE id = $1
                RETURNING extract(epoch FROM processed_at - created_at)::float8
                """,
                event.task_id, not passed,
            )
        metrics.messages.labels("completed").inc()
        metrics.e2e.observe(latency)
        logger.info("Completed task %s", event.task_id)
    except service.ItemNotFoundError as exc:
        raise PermanentModerationError(f"Item {event.item_id} was deleted") from exc
    except (service.ModelError, *TRANSIENT_DATABASE_ERRORS) as exc:
        raise TemporaryModerationError(str(exc) or type(exc).__name__) from exc


async def handle_with_retry(
    pool: asyncpg.Pool, event: ModerationEvent,
) -> tuple[Exception | None, int]:
    for attempt in range(MAX_ATTEMPTS):
        try:
            await process_event(pool, event)
        except TemporaryModerationError as exc:
            if attempt + 1 == MAX_ATTEMPTS:
                return exc, attempt + 1
            logger.warning("Moderation event %s failed on attempt %d: %s", event.event_id, attempt + 1, exc)
            await asyncio.sleep(backoff_delay(attempt))
            metrics.retries.inc()
        except PermanentModerationError as exc:
            return exc, attempt + 1
        except Exception as exc:
            logger.exception("Unexpected moderation error for event %s", event.event_id)
            return exc, attempt + 1
        else:
            return None, attempt + 1


def dlq_payload(message: ConsumerRecord, error: Exception, attempts: int) -> dict:
    original = message.value
    encoding = "json"
    if original is not None:
        try:
            original = original.decode("utf-8")
        except UnicodeDecodeError:
            original = b64encode(message.value).decode("ascii")
            encoding = "base64"
        else:
            try:
                parsed = json.loads(original)
                # Preserve invalid JSON (including NaN/Infinity) as the original text.
                json.dumps(parsed, allow_nan=False)
                original = parsed
            except (ValueError, RecursionError):
                encoding = "text"
    return {
        "original_message": original,
        "original_encoding": encoding,
        "error_type": type(error).__name__,
        "error_message": str(error) or type(error).__name__,
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "topic": message.topic,
        "partition": message.partition,
        "offset": message.offset,
    }


async def send_to_dlq(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    event: ModerationEvent | None,
    error: Exception,
    attempts: int,
) -> None:
    payload = dlq_payload(message, error, attempts)
    original = payload["original_message"]
    task_id = item_id = None
    if isinstance(original, dict):
        try:
            task_id = id_adapter.validate_python(original.get("task_id"), strict=True)
            item_id = id_adapter.validate_python(original.get("item_id"), strict=True)
        except ValidationError:
            pass

    while True:
        try:
            async with acquire(pool) as connection, connection.transaction():
                if event is not None and not await claim_event(connection, event.event_id):
                    metrics.messages.labels("duplicate").inc()
                    return
                latency = None
                if task_id is not None and item_id is not None:
                    latency = await connection.fetchval(
                        """
                        UPDATE moderation_results
                        SET status = 'failed', error_message = $3, processed_at = clock_timestamp()
                        WHERE id = $1 AND item_id = $2 AND status = 'pending'
                        RETURNING extract(epoch FROM processed_at - created_at)::float8
                        """,
                        task_id, item_id, payload["error_message"],
                    )
                await producer.send_and_wait(
                    DLQ_TOPIC, key=message.key, value=json.dumps(payload).encode(),
                    headers=[("trace_id", trace_id.get().encode())],
                )
                metrics.dlq.inc()
            metrics.messages.labels("failed").inc()
            if latency is not None:
                metrics.e2e.observe(latency)
            return
        except TRANSIENT_DATABASE_ERRORS as exc:
            logger.warning("Could not save failed moderation outcome, retrying: %s", exc)
            await asyncio.sleep(1)


async def handle_message(
    pool: asyncpg.Pool, producer: AIOKafkaProducer, consumer: AIOKafkaConsumer,
    message: ConsumerRecord,
) -> None:
    header = dict(getattr(message, "headers", ()) or ()).get("trace_id")
    with trace(header.decode("ascii", errors="replace") if header else None):
        await process_message(pool, producer, consumer, message)


async def process_message(
    pool: asyncpg.Pool, producer: AIOKafkaProducer, consumer: AIOKafkaConsumer,
    message: ConsumerRecord,
) -> None:
    event = None
    try:
        if message.value is None:
            raise PermanentModerationError("Empty moderation event")
        event = ModerationEvent.model_validate_json(message.value)
    except ValidationError as exc:
        error, attempts = PermanentModerationError(f"Invalid moderation event: {exc}"), 1
    except PermanentModerationError as exc:
        error, attempts = exc, 1
    else:
        error, attempts = await handle_with_retry(pool, event)

    if error is not None:
        await send_to_dlq(pool, producer, message, event, error, attempts)

    partition = TopicPartition(message.topic, message.partition)
    await consumer.commit({partition: message.offset + 1})


async def run(shutdown: asyncio.Event) -> None:
    while not shutdown.is_set():
        try:
            async with AsyncExitStack() as stack:
                pool = await create_pool()
                stack.push_async_callback(pool.close)
                producer = create_producer()
                stack.push_async_callback(producer.stop)
                await producer.start()
                consumer = AIOKafkaConsumer(
                    REQUESTS_TOPIC, bootstrap_servers=bootstrap_servers(),
                    group_id="moderation-worker", enable_auto_commit=False,
                    auto_offset_reset="earliest", request_timeout_ms=10_000,
                )
                stack.push_async_callback(consumer.stop)
                await consumer.start()
                while not shutdown.is_set():
                    # Poll one record so a stop request can leave prefetched offsets uncommitted.
                    records = await consumer.getmany(timeout_ms=500, max_records=1)
                    if shutdown.is_set():
                        break
                    for messages in records.values():
                        for message in messages:
                            await handle_message(pool, producer, consumer, message)
        except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
            if shutdown.is_set():
                return
            logger.warning("Moderation worker reconnecting: %s", exc)
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=1)
            except TimeoutError:
                pass


async def main() -> None:
    shutdown = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGTERM, signal.SIGINT)
    for signum in signals:
        loop.add_signal_handler(signum, shutdown.set)
    try:
        await run(shutdown)
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)


if __name__ == "__main__":
    configure_logging()
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    asyncio.run(main())
