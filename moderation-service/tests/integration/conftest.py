import os
import subprocess
import sysconfig
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit
from uuid import uuid4

import asyncpg
import httpx
import psycopg2
import pytest
from psycopg2 import sql

from clients.postgres.moderation import PostgresModerationStorage
from clients.redis.predictions import PredictionCache, create_redis
from main import app
from models.schemas import ItemCreate, UserCreate
from repositories.advertisements import ItemsRepository
from repositories.moderation import ModerationRepository
from repositories.users import UsersRepository
from routes.dependencies import get_moderation_repository
from settings import DEFAULT_DATABASE_URL, DEFAULT_REDIS_URL


@pytest.fixture(scope="session")
def database_url():
    """A new schema per run; never touch existing application tables."""
    admin_url = os.getenv("TEST_DATABASE_URL", DEFAULT_DATABASE_URL)
    name = "moderation_test_" + uuid4().hex
    parts = urlsplit(admin_url)
    query = dict(parse_qsl(parts.query))
    query["search_path"] = name
    url = parts._replace(query=urlencode(query)).geturl()
    admin = psycopg2.connect(admin_url, connect_timeout=5)
    admin.autocommit = True
    try:
        with admin.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        try:
            migration_cli = Path(sysconfig.get_path("scripts")) / (
                "pgmigrate.exe" if os.name == "nt" else "pgmigrate"
            )
            command = [
                str(migration_cli),
                "-d",
                str(Path(__file__).resolve().parents[2] / "db"),
                "-c",
                admin_url,
                "-m",
                name,
                "-t",
                "latest",
                "migrate",
                "-s",
                f"SET search_path TO {name}",
            ]
            # Applying the same migrations twice must be safe.
            for _ in range(2):
                subprocess.run(command, check=True, text=True, timeout=30)
            yield url
        finally:
            with admin.cursor() as cursor:
                cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))
    finally:
        admin.close()


@pytest.fixture
async def connection(database_url):
    connection = await asyncpg.connect(database_url, timeout=5)
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()


@pytest.fixture
def users(connection):
    return UsersRepository(connection)


@pytest.fixture
def items(connection):
    return ItemsRepository(connection)


@pytest.fixture
async def seller(users):
    return await users.create(
        UserCreate(
            first_name="Иван",
            last_name="O'Connor",
            is_verified=False,
            violations_qty=2,
        )
    )


@pytest.fixture
async def item(items, seller):
    return await items.create(
        ItemCreate(
            seller_id=seller.id,
            name="Велосипед",
            description="It's a city bicycle",
            category=7,
            images_qty=0,
        )
    )


@pytest.fixture
def redis_url():
    return os.getenv("TEST_REDIS_URL", DEFAULT_REDIS_URL)


@pytest.fixture
async def prediction_cache(redis_url):
    prefix = f"moderation:test:{uuid4().hex}"
    async with create_redis(redis_url) as redis:
        await redis.ping()
        cache = PredictionCache(redis, prefix=prefix)
        try:
            yield cache
        finally:
            for namespace in {prefix, cache.prefix}:
                keys = [key async for key in redis.scan_iter(match=f"{namespace}:*")]
                if keys:
                    await redis.delete(*keys)


@pytest.fixture
def moderation(connection, prediction_cache):
    return ModerationRepository(PostgresModerationStorage(connection), prediction_cache)


@pytest.fixture
async def api(moderation):
    app.dependency_overrides[get_moderation_repository] = lambda: moderation
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            yield client
    finally:
        app.dependency_overrides.pop(get_moderation_repository)
