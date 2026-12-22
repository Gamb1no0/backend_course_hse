from contextlib import asynccontextmanager

import asyncpg

from observability import metrics
from settings import Settings

ACQUIRE_TIMEOUT_S = Settings.from_env().acquire_timeout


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


TRANSIENT_DATABASE_ERRORS = (
    OSError,  # Includes connection failures and timeouts.
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.SerializationError,
    asyncpg.DeadlockDetectedError,
    asyncpg.QueryCanceledError,
)


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        Settings.from_env().database_url,
        min_size=0,
        max_size=10,
        timeout=2,
        command_timeout=5,
    )
