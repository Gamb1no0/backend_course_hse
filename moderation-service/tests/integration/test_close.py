import asyncio
from unittest.mock import AsyncMock

import asyncpg
import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from clients.postgres.moderation import PostgresModerationStorage
from models.schemas import ItemCreate, UserCreate
from repositories.advertisements import ItemsRepository
from repositories.moderation import ModerationRepository
from repositories.users import UsersRepository

pytestmark = pytest.mark.integration


async def test_close_removes_predictions_and_rejects_new_ones(
    api,
    connection,
    items,
    item,
    moderation,
    prediction_cache,
    seller,
):
    unrelated = await items.create(ItemCreate(seller_id=seller.id, name="Other", description="", category=7))
    unrelated_task = await moderation.create_task(unrelated.id)
    completed = await moderation.create_task(item.id)
    pending = await moderation.create_task(item.id)
    await connection.execute(
        "UPDATE moderation_results SET status = 'completed', is_violation = TRUE, processed_at = now() WHERE id = $1",
        completed,
    )
    assert (await api.post("/simple_predict", json={"item_id": item.id})).status_code == 200
    assert (await api.get(f"/moderation_result/{completed}")).status_code == 200
    assert await prediction_cache.get_item(item.id) is False
    assert await prediction_cache.get_result(completed) is not None
    await prediction_cache.set_item(unrelated.id, True)

    response = await api.post("/close", json={"item_id": item.id})
    assert response.status_code == 204
    assert response.content == b""
    assert (await items.get_by_id(item.id)).is_closed is True
    assert (
        await connection.fetchval("SELECT count(*) FROM moderation_results WHERE item_id = $1", item.id) == 0
    )
    assert await prediction_cache.get_item(item.id) is None
    assert await prediction_cache.get_result(completed) is None
    assert await prediction_cache.get_item(unrelated.id) is True
    assert await moderation.get_result(unrelated_task) is not None

    for task_id in (completed, pending):
        assert (await api.get(f"/moderation_result/{task_id}")).status_code == 404
    for path in ("/simple_predict", "/async_predict"):
        assert (await api.post(path, json={"item_id": item.id})).status_code == 404
    assert (await api.post("/close", json={"item_id": item.id})).status_code == 204


async def test_close_nonexistent_item_returns_404(api):
    response = await api.post("/close", json={"item_id": 2_147_483_647})
    assert response.status_code == 404
    assert response.json() == {"detail": "Item not found"}


async def test_close_ignores_stale_keys_if_redis_invalidation_fails(
    api,
    items,
    item,
    moderation,
    prediction_cache,
    monkeypatch,
):
    task_id = await moderation.create_task(item.id)
    await prediction_cache.set_item(item.id, False)

    before = REGISTRY.get_sample_value("cache_requests_total", {"result": "error"})
    old_key = prediction_cache._item_key(item.id)
    with monkeypatch.context() as patch:
        patch.setattr(prediction_cache, "delete", AsyncMock(side_effect=ConnectionError("offline")))
        assert (await api.post("/close", json={"item_id": item.id})).status_code == 204

    assert REGISTRY.get_sample_value("cache_requests_total", {"result": "error"}) - before == 1
    assert await prediction_cache.redis.exists(old_key)
    assert (await items.get_by_id(item.id)).is_closed is True
    assert await moderation.get_result(task_id) is None
    assert (await api.post("/simple_predict", json={"item_id": item.id})).status_code == 404
    assert (await api.post("/close", json={"item_id": item.id})).status_code == 204
    assert await prediction_cache.get_item(item.id) is None


async def test_close_during_inference_prevents_cache_refill(database_url, prediction_cache):
    async with asyncpg.create_pool(database_url, min_size=1, max_size=1) as pool:
        items = ItemsRepository(pool)
        moderation = ModerationRepository(PostgresModerationStorage(pool), prediction_cache)
        seller = await UsersRepository(pool).create(UserCreate(first_name="Test", last_name="Seller"))
        item = await items.create(ItemCreate(seller_id=seller.id, name="Bike", description="", category=7))
        started = asyncio.Event()
        resume = asyncio.Event()

        async def predict(_verified, _images):
            started.set()
            await resume.wait()
            return True

        result = asyncio.create_task(moderation.get_prediction(item.id, predict))
        try:
            await asyncio.wait_for(started.wait(), timeout=3)
            assert await moderation.close_item(item.id) is True
            resume.set()
            assert await asyncio.wait_for(result, timeout=3) is None
            assert await prediction_cache.get_item(item.id) is None
        finally:
            resume.set()
            await asyncio.gather(result, return_exceptions=True)
            await pool.execute("DELETE FROM advertisements WHERE id = $1", item.id)
            await pool.execute("DELETE FROM users WHERE id = $1", seller.id)
