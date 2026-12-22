import asyncio
import logging

import asyncpg

from clients.postgres.pool import create_pool
from observability.tracing import configure_logging, trace

logger = logging.getLogger(__name__)
CLEANUP_LOCK_KEY = int.from_bytes(b"modclean", "big")


async def cleanup(connection: asyncpg.Connection) -> bool:
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1)", CLEANUP_LOCK_KEY):
        return False

    try:
        async with connection.transaction():
            outbox = await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - interval '24 hours'",
            )
            processed = await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '168 hours'",
            )
    finally:
        await connection.fetchval("SELECT pg_advisory_unlock($1)", CLEANUP_LOCK_KEY)

    logger.info("Removed %s outbox rows and %s processed events", outbox.split()[-1], processed.split()[-1])
    return True


async def run() -> None:
    pool = await create_pool()
    async with pool, pool.acquire(timeout=1) as connection:
        if not await cleanup(connection):
            logger.info("Outbox cleanup is already running")


if __name__ == "__main__":
    configure_logging()
    with trace(None):
        asyncio.run(run())
