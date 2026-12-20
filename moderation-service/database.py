"""PostgreSQL and Redis connections for the application."""

import os
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request

from tracing import configure_logging
from moderation import ModerationRepository
from prediction_cache import PredictionCache, create_redis

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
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
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        min_size=0,
        max_size=10,
        timeout=2,
        command_timeout=5,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    pool = await create_pool()
    app.state.pool = pool
    try:
        async with create_redis() as redis:
            app.state.prediction_cache = PredictionCache(redis)
            yield
    finally:
        await pool.close()


async def get_moderation_repository(request: Request) -> ModerationRepository:
    return ModerationRepository(request.app.state.pool, request.app.state.prediction_cache)
