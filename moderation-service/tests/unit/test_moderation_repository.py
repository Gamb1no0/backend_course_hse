from contextlib import nullcontext
from unittest.mock import AsyncMock, Mock

import pytest
from redis.exceptions import ConnectionError

from clients.postgres.moderation import PostgresModerationStorage
from clients.redis.predictions import PredictionCache
from models.schemas import ModerationResult, PredictRequest
from repositories.moderation import ModerationRepository


@pytest.fixture
def repo():
    sql = Mock(spec=PostgresModerationStorage)
    redis = Mock(spec=PredictionCache)
    redis.get_item.return_value = redis.get_result.return_value = None
    sql.lock_open_item.return_value = nullcontext(True)
    sql.lock_result.return_value = nullcontext(True)
    sql.get_prediction_data.return_value = PredictRequest(
        item_id=8,
        seller_id=2,
        is_verified_seller=False,
        name="Bike",
        description="Used",
        category=1,
        images_qty=0,
    )
    return ModerationRepository(sql, redis)


@pytest.fixture
def completed():
    return ModerationResult(task_id=17, status="completed", is_violation=False, error_message=None)


@pytest.mark.parametrize("cached", [True, False])
async def test_item_hit_skips_sql_and_inference(repo, cached):
    predict = AsyncMock()
    repo.cache.get_item.return_value = cached
    assert await repo.get_prediction(8, predict) is cached
    repo.cache.get_item.assert_awaited_once_with(8)
    assert not repo.storage.mock_calls
    predict.assert_not_awaited()
    repo.cache.set_item.assert_not_awaited()


@pytest.mark.parametrize("offline", [False, True])
async def test_item_miss_or_error_reads_postgres(repo, offline):
    if offline:
        repo.cache.get_item.side_effect = ConnectionError()
    predict = AsyncMock(return_value=False)
    assert await repo.get_prediction(8, predict) is False
    repo.storage.get_prediction_data.assert_awaited_once_with(8)
    predict.assert_awaited_once_with(False, 0)
    repo.storage.lock_open_item.assert_called_once_with(8)
    repo.cache.set_item.assert_awaited_once_with(8, False)


async def test_missing_item_is_not_computed_or_cached(repo):
    repo.storage.get_prediction_data.return_value = None
    predict = AsyncMock()
    assert await repo.get_prediction(8, predict) is None
    predict.assert_not_awaited()
    repo.cache.set_item.assert_not_awaited()


async def test_close_race_does_not_restore_item(repo):
    repo.storage.lock_open_item.return_value = nullcontext(False)
    assert await repo.get_prediction(8, AsyncMock(return_value=True)) is None
    repo.cache.set_item.assert_not_awaited()


async def test_task_hit_skips_sql(repo, completed):
    repo.cache.get_result.return_value = completed
    assert await repo.get_result(17) is completed
    assert not repo.storage.mock_calls
    repo.cache.set_result.assert_not_awaited()


@pytest.mark.parametrize("exists", [True, False])
async def test_result_miss_rechecks_before_cache_fill(repo, completed, exists):
    repo.storage.get_result.return_value = completed
    repo.storage.lock_result.return_value = nullcontext(exists)
    assert await repo.get_result(17) == (completed if exists else None)
    repo.storage.get_result.assert_awaited_once_with(17)
    repo.storage.lock_result.assert_called_once_with(17)
    if exists:
        repo.cache.set_result.assert_awaited_once_with(completed)
    else:
        repo.cache.set_result.assert_not_awaited()


@pytest.mark.parametrize(
    "result",
    [
        None,
        ModerationResult(
            task_id=17,
            status="pending",
            is_violation=None,
            error_message=None,
        ),
    ],
)
async def test_pending_or_missing_result_is_never_cached(repo, result):
    repo.storage.get_result.return_value = result
    assert await repo.get_result(17) == result
    repo.storage.lock_result.assert_not_called()
    repo.cache.set_result.assert_not_awaited()


@pytest.mark.parametrize("ids", [None, [], [13, 21]])
async def test_invalidate_only_when_item_exists(repo, ids):
    repo.storage.close_item.return_value = nullcontext(ids)
    assert await repo.close_item(8) is (ids is not None)
    repo.storage.close_item.assert_called_once_with(8)
    if ids is None:
        repo.cache.delete.assert_not_awaited()
    else:
        repo.cache.delete.assert_awaited_once_with(8, ids)


async def test_create_task_delegates_only_to_postgres(repo):
    repo.storage.create_task.return_value = 22
    assert await repo.create_task(8) == 22
    repo.storage.create_task.assert_awaited_once_with(8)
    assert not repo.cache.mock_calls
