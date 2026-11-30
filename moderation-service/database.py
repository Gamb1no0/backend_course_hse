"""One asyncpg connection pool per application lifespan."""

import os
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request

from repository import ItemsRepository

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
        min_size=1,
        max_size=10,
        timeout=5,
        command_timeout=5,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = await create_pool()
    app.state.pool = pool
    try:
        yield
    finally:
        await pool.close()


def get_items_repository(request: Request) -> ItemsRepository:
    return ItemsRepository(request.app.state.pool)
