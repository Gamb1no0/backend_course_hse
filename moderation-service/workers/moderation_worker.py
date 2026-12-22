import asyncio
import json
import logging
import os
import random
import signal
from base64 import b64encode
from contextlib import AsyncExitStack
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server
from pydantic import ValidationError

from clients.kafka.broker import create_consumer, create_producer
from clients.postgres.events import EventStorage, UnknownTask
from clients.postgres.pool import TRANSIENT_DATABASE_ERRORS, acquire, create_pool
from models.events import DLQ_TOPIC, ModerationEvent
from observability import metrics
from observability.tracing import configure_logging, trace, trace_id
from repositories.advertisements import ItemsRepository
from services import model as service

logger = logging.getLogger("moderation.worker")
MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_MAX = 8.0
BACKOFF_JITTER = 0.25


class TemporaryModerationError(Exception):
    """The same message may succeed on another attempt."""


class PermanentModerationError(Exception):
    """The message cannot be processed."""


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE * 2**attempt, BACKOFF_MAX) + random.uniform(0, BACKOFF_JITTER)


async def process_event(pool: asyncpg.Pool, event: ModerationEvent) -> None:
    try:
        # Never hold a PostgreSQL connection while waiting for inference.
        async with acquire(pool) as connection:
            if await EventStorage(connection).skipped(event):
                metrics.messages.labels("duplicate").inc()
                return
        try:
            passed = await service.simple_predict(event.item_id, ItemsRepository(pool))
        except service.ItemNotFoundError:
            async with acquire(pool) as connection:
                if await EventStorage(connection).closed(event.item_id):
                    metrics.messages.labels("duplicate").inc()
                    return
            raise

        async with acquire(pool) as connection, connection.transaction():
            store = EventStorage(connection)
            if not await store.claim(event.event_id):
                metrics.messages.labels("duplicate").inc()
                return
            latency = await store.complete(event, passed)
        if latency is None:
            metrics.messages.labels("duplicate").inc()
            return
        metrics.messages.labels("completed").inc()
        metrics.e2e.observe(latency)
        logger.info("Completed task %s", event.task_id)
    except UnknownTask as exc:
        raise PermanentModerationError(str(exc)) from exc
    except service.ItemNotFoundError as exc:
        raise PermanentModerationError(f"Item {event.item_id} was deleted") from exc
    except (service.ModelError, *TRANSIENT_DATABASE_ERRORS) as exc:
        raise TemporaryModerationError(str(exc) or type(exc).__name__) from exc


async def handle_with_retry(
    pool: asyncpg.Pool,
    event: ModerationEvent,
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
    # A malformed message must not change a task just because its JSON contains an ID.
    # A failed DB or broker operation escapes to run(): reconnect with the offset
    # uncommitted instead of looping forever and blocking graceful shutdown.
    latency = None
    async with acquire(pool) as connection, connection.transaction():
        if event is not None:
            store = EventStorage(connection)
            if not await store.claim(event.event_id):
                metrics.messages.labels("duplicate").inc()
                return
            latency = await store.fail(event.task_id, event.item_id, payload["error_message"])
        await producer.send_and_wait(
            DLQ_TOPIC,
            key=message.key,
            value=json.dumps(payload).encode(),
            headers=[("trace_id", trace_id.get().encode())],
        )
    metrics.dlq.inc()
    metrics.messages.labels("failed").inc()
    logger.warning("Sent offset %s to DLQ after %s attempts", message.offset, attempts)
    if latency is not None:
        metrics.e2e.observe(latency)


async def handle_message(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    message: ConsumerRecord,
) -> None:
    header = dict(getattr(message, "headers", ()) or ()).get("trace_id")
    with trace(header.decode("ascii", errors="replace") if header else None):
        logger.info("Received %s partition=%s offset=%s", message.topic, message.partition, message.offset)
        await process_message(pool, producer, consumer, message)


async def process_message(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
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
                consumer = create_consumer()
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
    start_http_server(
        int(os.getenv("WORKER_METRICS_PORT", "8001")), addr=os.getenv("METRICS_HOST", "127.0.0.1")
    )
    asyncio.run(main())
