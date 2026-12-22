import asyncio

import pytest

from clients.redis.predictions import PREDICTION_TTL_SECONDS, PredictionCache
from models.schemas import ModerationResult

pytestmark = pytest.mark.integration


async def test_redis_stores_and_deletes_both_types_of_prediction(prediction_cache):
    cache = prediction_cache
    result = ModerationResult(task_id=7, status="completed", is_violation=False, error_message=None)

    assert await cache.get_item(7) is None
    assert await cache.get_result(7) is None
    await cache.set_item(7, False)
    await cache.set_item(8, True)
    await cache.set_result(result)
    assert await cache.get_item(7) is False
    assert await cache.get_result(7) == result
    for key in (f"{cache.prefix}:item:7", f"{cache.prefix}:task:7"):
        assert 0 < await cache.redis.ttl(key) <= PREDICTION_TTL_SECONDS

    await cache.delete(7, [7])
    assert await cache.get_item(7) is None
    assert await cache.get_result(7) is None
    assert await cache.get_item(8) is True
    await cache.delete(7, [7])


async def test_redis_expires_predictions(prediction_cache):
    cache = PredictionCache(prediction_cache.redis, prefix=prediction_cache.prefix, ttl_seconds=1)
    result = ModerationResult(task_id=9, status="failed", is_violation=None, error_message="Ошибка")
    await cache.set_item(9, True)
    await cache.set_result(result)
    assert await cache.get_result(9) == result
    assert await cache.get_item(9) is True

    async with asyncio.timeout(3):
        while await cache.get_item(9) is not None or await cache.get_result(9) is not None:
            await asyncio.sleep(0.05)


async def test_simple_prediction_cache_hit_skips_sql_and_inference(
    api,
    item,
    connection,
    prediction_cache,
    model_sleep,
):
    first = await api.post("/simple_predict", json={"item_id": item.id})
    assert first.status_code == 200
    assert first.json() is False
    assert await prediction_cache.get_item(item.id) is False

    queries = []
    with connection.query_logger(queries.append):
        second = await api.post("/simple_predict", json={"item_id": item.id})
    await asyncio.sleep(0)
    assert second.status_code == 200
    assert second.json() is False
    assert queries == []
    model_sleep.assert_awaited_once()


async def test_terminal_task_cache_hit_skips_sql(api, moderation, connection, item, prediction_cache):
    task_id = await moderation.create_task(item.id)
    path = f"/moderation_result/{task_id}"
    pending = await api.get(path)
    assert pending.status_code == 200
    assert pending.json()["status"] == "pending"
    assert await prediction_cache.get_result(task_id) is None
    await connection.execute(
        "UPDATE moderation_results SET status = 'completed', is_violation = FALSE, processed_at = now() WHERE id = $1",
        task_id,
    )

    first = await api.get(path)
    assert first.status_code == 200
    assert first.json()["status"] == "completed"
    assert await prediction_cache.get_result(task_id) == ModerationResult(**first.json())

    queries = []
    with connection.query_logger(queries.append):
        second = await api.get(path)
    await asyncio.sleep(0)
    assert second.status_code == 200
    assert second.json() == first.json()
    assert queries == []
