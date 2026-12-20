from contextlib import asynccontextmanager

import asyncpg

import metrics

ACQUIRE_TIMEOUT_S = 0.25


class PoolTimeout(TimeoutError):
    """No PostgreSQL connection available before the deadline."""


@asynccontextmanager
async def acquire(db: asyncpg.Pool | asyncpg.Connection):
    if not isinstance(db, asyncpg.Pool):
        yield db
        return

    try:
        connection = await db.acquire(timeout=ACQUIRE_TIMEOUT_S)
    except TimeoutError as exc:
        metrics.db_timeouts.inc()
        raise PoolTimeout("PostgreSQL pool exhausted") from exc
    with metrics.db_in_use.track_inprogress():
        try:
            yield connection
        finally:
            await db.release(connection, timeout=5)
