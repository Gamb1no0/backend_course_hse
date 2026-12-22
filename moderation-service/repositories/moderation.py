"""Cache-aside policy. Transactions and queries belong to the PostgreSQL storage."""

import logging
from collections.abc import Awaitable, Callable

from redis.exceptions import RedisError

from clients.postgres.moderation import PostgresModerationStorage
from clients.redis.predictions import PredictionCache
from models.schemas import ModerationResult
from observability import metrics

logger = logging.getLogger(__name__)


class ModerationRepository:
    def __init__(self, storage: PostgresModerationStorage, cache: PredictionCache):
        self.storage = storage
        self.cache = cache

    @staticmethod
    async def _read_cache(operation):
        try:
            value = await operation
        except (RedisError, OSError, ValueError):
            metrics.cache.labels("error").inc()
            logger.warning("Cache read failed, falling back to PostgreSQL", exc_info=True)
            return None
        metrics.cache.labels("miss" if value is None else "hit").inc()
        return value

    @staticmethod
    async def _write_cache(operation):
        try:
            await operation
        except (RedisError, OSError):
            metrics.cache.labels("error").inc()
            logger.warning("Cache write failed", exc_info=True)

    async def get_prediction(
        self,
        item_id: int,
        predict: Callable[[bool, int], Awaitable[bool]],
    ) -> bool | None:
        cached = await self._read_cache(self.cache.get_item(item_id))
        if cached is not None:
            return cached

        data = await self.storage.get_prediction_data(item_id)
        if data is None:
            return None
        result = await predict(data.is_verified_seller, data.images_qty)

        # Close may have run while the model was busy. Recheck before writing.
        async with self.storage.lock_open_item(item_id) as exists:
            if not exists:
                return None
            await self._write_cache(self.cache.set_item(item_id, result))
            return result

    async def create_task(self, item_id: int) -> int | None:
        return await self.storage.create_task(item_id)

    async def get_result(self, task_id: int) -> ModerationResult | None:
        cached = await self._read_cache(self.cache.get_result(task_id))
        if cached is not None:
            return cached
        result = await self.storage.get_result(task_id)
        if result is None or result.status == "pending":
            return result
        async with self.storage.lock_result(task_id) as exists:
            if not exists:
                return None
            await self._write_cache(self.cache.set_result(result))
            return result

    async def close_item(self, item_id: int) -> bool:
        async with self.storage.close_item(item_id) as task_ids:
            if task_ids is None:
                return False
            try:
                await self.cache.delete(item_id, task_ids)
            except (RedisError, OSError):
                metrics.cache.labels("error").inc()
                logger.warning("Cache invalidation failed, switching key prefix", exc_info=True)
                self.cache.prefix = self.cache.new_prefix()
            return True
