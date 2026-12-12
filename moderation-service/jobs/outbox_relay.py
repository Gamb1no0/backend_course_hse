import asyncio
import logging
from contextlib import AsyncExitStack

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from database import TRANSIENT_DATABASE_ERRORS, create_pool
from jobs.kafka import create_producer

logger = logging.getLogger(__name__)


async def publish_batch(
    connection: asyncpg.Connection, producer: AIOKafkaProducer, batch_size: int = 20,
) -> int:
    async with connection.transaction():
        rows = await connection.fetch(
            """
            SELECT event_id, topic, key, payload::text AS payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            batch_size,
        )
        for row in rows:
            await producer.send_and_wait(
                row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
            )
            await connection.execute(
                "UPDATE outbox SET published_at = now() WHERE event_id = $1", row["event_id"],
            )
    return len(rows)


async def run() -> None:
    while True:
        try:
            async with AsyncExitStack() as stack:
                pool = await create_pool()
                stack.push_async_callback(pool.close)
                producer = create_producer()
                stack.push_async_callback(producer.stop)
                await producer.start()

                while True:
                    async with pool.acquire() as connection:
                        published = await publish_batch(connection, producer)
                    if not published:
                        await asyncio.sleep(1)
        except (KafkaError, *TRANSIENT_DATABASE_ERRORS) as exc:
            logger.warning("Outbox relay unavailable, retrying: %s", exc)
            await asyncio.sleep(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run())
