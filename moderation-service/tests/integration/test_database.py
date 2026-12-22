import asyncio
from functools import partial

import asyncpg
import httpx
import pytest

from clients.postgres.moderation import PostgresModerationStorage
from clients.redis.predictions import PredictionCache
from main import app
from models.schemas import ItemCreate, UserCreate
from repositories.advertisements import ItemsRepository
from repositories.users import UsersRepository
from routes import dependencies as database

pytestmark = pytest.mark.integration


async def test_create_and_read_user(users, seller):
    assert seller.id > 0
    assert seller.first_name == "Иван"
    assert seller.last_name == "O'Connor"
    assert seller.is_verified is False
    assert seller.violations_qty == 2
    assert await users.get_by_id(seller.id) == seller


async def test_create_and_read_item(items, item, seller):
    assert item.id > 0
    assert item.seller_id == seller.id
    assert item.name == "Велосипед"
    assert item.description == "It's a city bicycle"
    assert item.category == 7
    assert item.images_qty == 0
    assert item.is_closed is False
    assert await items.get_by_id(item.id) == item


async def test_missing_records(users, items):
    assert await users.get_by_id(2_147_483_647) is None
    assert await items.get_by_id(2_147_483_647) is None
    assert await items.get_prediction_data(2_147_483_647) is None


async def test_join_returns_features_from_correct_seller(connection, users, items, item, seller):
    await users.create(UserCreate(first_name="Other", last_name="Seller", is_verified=True))
    queries = []
    with connection.query_logger(queries.append):
        data = await items.get_prediction_data(item.id)
    # asyncpg schedules query log callbacks on the event loop.
    await asyncio.sleep(0)
    assert len(queries) == 1
    assert "JOIN users" in queries[0].query
    assert queries[0].args == (item.id,)
    assert data.model_dump() == {
        "item_id": item.id,
        "seller_id": seller.id,
        "is_verified_seller": False,
        "name": item.name,
        "description": item.description,
        "category": 7,
        "images_qty": 0,
    }


@pytest.mark.parametrize(
    "verified,images,expected",
    [(True, 0, True), (True, 1, True), (False, 0, False), (False, 1, True)],
)
async def test_prediction_from_database(api, connection, item, seller, verified, images, expected):
    await connection.execute("UPDATE users SET is_verified = $1 WHERE id = $2", verified, seller.id)
    await connection.execute("UPDATE advertisements SET images_qty = $1 WHERE id = $2", images, item.id)
    response = await api.post("/simple_predict", json={"item_id": item.id})
    assert response.status_code == 200
    assert response.json() is expected
    full_response = await api.post(
        "/predict",
        json={
            "seller_id": seller.id,
            "is_verified_seller": verified,
            "item_id": item.id,
            "name": item.name,
            "description": item.description,
            "category": item.category,
            "images_qty": images,
        },
    )
    assert full_response.status_code == 200
    assert full_response.json() is response.json()


async def test_missing_item_returns_404(api):
    response = await api.post("/simple_predict", json={"item_id": 2_147_483_647})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


async def test_item_requires_existing_seller(items):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await items.create(
            ItemCreate(
                seller_id=2_147_483_647,
                name="Bike",
                description="City bike",
                category=7,
            )
        )


@pytest.mark.parametrize(
    "query",
    [
        "UPDATE users SET violations_qty = -1 WHERE id = $1",
        "UPDATE advertisements SET images_qty = -1 WHERE seller_id = $1",
    ],
)
async def test_database_rejects_negative_counts(connection, item, seller, query):
    with pytest.raises(asyncpg.CheckViolationError):
        await connection.execute(query, seller.id)


async def test_real_pool_lifecycle(database_url, redis_url, prediction_cache, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("REDIS_URL", redis_url)
    monkeypatch.setattr(database, "PredictionCache", partial(PredictionCache, prefix=prediction_cache.prefix))
    # No dependency overrides: exercise application startup, real pool and shutdown.
    async with app.router.lifespan_context(app):
        pool = app.state.pool
        user = await UsersRepository(pool).create(
            UserCreate(
                first_name="Pool",
                last_name="Seller",
                is_verified=True,
            )
        )
        item = await ItemsRepository(pool).create(
            ItemCreate(
                seller_id=user.id,
                name="Bike",
                description="City bike",
                category=7,
            )
        )
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                response = await client.post("/simple_predict", json={"item_id": item.id})
            assert response.status_code == 200
            assert response.json() is True
            assert await prediction_cache.get_item(item.id) is True
        finally:
            await pool.execute("DELETE FROM advertisements WHERE id = $1", item.id)
            await pool.execute("DELETE FROM users WHERE id = $1", user.id)
    assert pool.is_closing()


async def test_exhausted_pool_returns_503_then_recovers(api, moderation, database_url):
    async with asyncpg.create_pool(database_url, min_size=1, max_size=1) as pool:
        moderation.storage = PostgresModerationStorage(pool)
        body = {"item_id": 2_147_483_647}
        async with pool.acquire(timeout=2):
            async with asyncio.timeout(1.5):
                response = await api.post("/simple_predict", json=body)
            assert response.status_code == 503
        # The next lookup reaches the database after the slot is released.
        assert (await api.post("/simple_predict", json=body)).status_code == 404
