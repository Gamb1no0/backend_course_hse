import asyncio
import logging
import os
from contextlib import AsyncExitStack

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server

from clients.kafka.broker import create_producer
from clients.postgres.events import EventStorage
from clients.postgres.pool import TRANSIENT_DATABASE_ERRORS, acquire, create_pool
from observability import metrics
from observability.tracing import configure_logging, trace

logger = logging.getLogger("moderation.relay")


async def measure_outbox(connection: asyncpg.Connection):
    row = await EventStorage(connection).backlog()
    metrics.unpublished.set(row["pending"])
    metrics.oldest_age.set(row["age"])


async def publish_batch(
    connection: asyncpg.Connection,
    producer: AIOKafkaProducer,
    batch_size: int = 20,
) -> int:
    async with connection.transaction():
        store = EventStorage(connection)
        rows = await store.pending(batch_size)
        for row in rows:
            with trace(row["trace_id"]) as request_id:
                await producer.send_and_wait(
                    row["topic"],
                    key=row["key"].encode(),
                    value=row["payload"].encode(),
                    headers=[("trace_id", request_id.encode())],
                )
                logger.info("Published event %s", row["event_id"])
            await store.mark_published(row["event_id"])
    return len(rows)


async def run() -> None:
    while True:
        try:
            async with AsyncExitStack() as stack:
                pool = await create_pool()
                stack.push_async_callback(pool.close)
                # Refresh even when the Kafka connection cannot be established.
                async with acquire(pool) as connection:
                    await measure_outbox(connection)
                producer = create_producer()
                stack.push_async_callback(producer.stop)
                await producer.start()

                while True:
                    async with acquire(pool) as connection:
                        await measure_outbox(connection)
                        published = await publish_batch(connection, producer)
                    if not published:
                        await asyncio.sleep(1)
        except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
            logger.warning("Outbox relay unavailable, retrying: %s", exc)
            await asyncio.sleep(1)


if __name__ == "__main__":
    configure_logging()
    start_http_server(
        int(os.getenv("RELAY_METRICS_PORT", "8002")), addr=os.getenv("METRICS_HOST", "127.0.0.1")
    )
    asyncio.run(run())
