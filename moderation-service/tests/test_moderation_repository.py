from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import asyncpg
import pytest

from moderation import ModerationRepository
from prediction_cache import PredictionCache
from schemas import ModerationResult


@pytest.fixture
def moderation():
    db = Mock(spec=asyncpg.Connection)
    db.transaction.return_value = nullcontext()
    cache = Mock(spec=PredictionCache)
    cache.get_item.return_value = None
    cache.get_result.return_value = None
    return ModerationRepository(db, cache)


@pytest.fixture
def completed():
    return ModerationResult(task_id=17, status="completed", is_violation=False, error_message=None)


@pytest.mark.parametrize("cached", [True, False])
async def test_item_cache_hit_skips_database_and_model(moderation, cached):
    predict = AsyncMock()
    moderation.cache.get_item.return_value = cached

    assert await moderation.get_prediction(8, predict) is cached
    moderation.cache.get_item.assert_awaited_once_with(8)
    moderation.db.fetchrow.assert_not_awaited()
    moderation.db.transaction.assert_not_called()
    predict.assert_not_awaited()
    moderation.cache.set_item.assert_not_awaited()


async def test_item_cache_miss_reads_database_and_caches_prediction(moderation):
    moderation.db.fetchrow.return_value = {
        "item_id": 8, "seller_id": 2, "is_verified_seller": False,
        "name": "Bike", "description": "Used", "category": 1, "images_qty": 0,
    }
    moderation.db.fetchval.return_value = 8
    predict = AsyncMock(return_value=False)

    assert await moderation.get_prediction(8, predict) is False
    moderation.cache.get_item.assert_awaited_once_with(8)
    assert moderation.db.fetchrow.await_args.args[1:] == (8,)
    assert moderation.db.fetchval.await_args.args[1:] == (8,)
    predict.assert_awaited_once_with(False, 0)
    moderation.cache.set_item.assert_awaited_once_with(8, False)


async def test_missing_item_is_not_computed_or_cached(moderation):
    moderation.db.fetchrow.return_value = None
    predict = AsyncMock()

    assert await moderation.get_prediction(8, predict) is None
    predict.assert_not_awaited()
    moderation.cache.set_item.assert_not_awaited()


async def test_task_cache_hit_skips_database(moderation, completed):
    moderation.cache.get_result.return_value = completed

    assert await moderation.get_result(17) is completed
    moderation.cache.get_result.assert_awaited_once_with(17)
    moderation.db.transaction.assert_not_called()
    moderation.cache.set_result.assert_not_awaited()


async def test_task_cache_miss_loads_and_caches_result(moderation, completed):
    moderation.db.fetchrow.return_value = completed.model_dump()
    moderation.db.fetchval.return_value = 17

    assert await moderation.get_result(17) == completed
    moderation.cache.get_result.assert_awaited_once_with(17)
    assert moderation.db.fetchrow.await_args.args[1:] == (17,)
    assert moderation.db.fetchval.await_args.args[1:] == (17,)
    moderation.cache.set_result.assert_awaited_once_with(completed)


@pytest.mark.parametrize(
    "row", [None, {"task_id": 17, "status": "pending", "is_violation": None, "error_message": None}],
)
async def test_task_without_outcome_is_not_cached(moderation, row):
    moderation.db.fetchrow.return_value = row

    assert await moderation.get_result(17) == (ModerationResult(**row) if row else None)
    moderation.db.transaction.assert_not_called()
    moderation.db.fetchval.assert_not_awaited()
    moderation.cache.set_result.assert_not_awaited()


async def test_close_invalidates_item_and_deleted_task_ids(moderation):
    moderation.db.fetchval.return_value = 8
    moderation.db.fetch.return_value = [{"id": 13}, {"id": 21}]

    assert await moderation.close_item(8) is True
    assert moderation.db.fetchval.await_args.args[1:] == (8,)
    assert moderation.db.fetch.await_args.args[1:] == (8,)
    moderation.cache.delete.assert_awaited_once_with(8, [13, 21])


async def test_close_missing_item_does_not_invalidate_cache(moderation):
    moderation.db.fetchval.return_value = None

    assert await moderation.close_item(8) is False
    moderation.db.fetch.assert_not_awaited()
    moderation.cache.delete.assert_not_awaited()
