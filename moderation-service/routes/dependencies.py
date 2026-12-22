from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from clients.postgres.moderation import PostgresModerationStorage
from clients.postgres.pool import create_pool
from clients.redis.predictions import PredictionCache, create_redis
from observability.tracing import configure_logging
from repositories.moderation import ModerationRepository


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
    return ModerationRepository(
        PostgresModerationStorage(request.app.state.pool), request.app.state.prediction_cache
    )
