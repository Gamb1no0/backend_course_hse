import logging
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import asyncpg
from pydantic import AwareDatetime, BaseModel, ConfigDict
from redis.exceptions import RedisError

import metrics
from connections import acquire
from prediction_cache import PredictionCache
from repository import ItemsRepository
from schemas import ModerationResult, PositiveId
from tracing import trace_id

logger = logging.getLogger(__name__)

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


class ModerationEvent(BaseModel):
    model_config = ConfigDict(strict=True)

    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId
    created_at: AwareDatetime


class ModerationRepository:
    def __init__(self, db: asyncpg.Pool | asyncpg.Connection, cache: PredictionCache):
        self.db = db
        self.cache = cache

    @asynccontextmanager
    async def _transaction(self):
        async with acquire(self.db) as connection, connection.transaction():
            yield connection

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
        self, item_id: int, predict: Callable[[bool, int], Awaitable[bool]],
    ) -> bool | None:
        cached = await self._read_cache(self.cache.get_item(item_id))
        if cached is not None:
            return cached

        data = await ItemsRepository(self.db).get_prediction_data(item_id)
        if data is None:
            return None
        result = await predict(data.is_verified_seller, data.images_qty)

        # Recheck after inference and lock until the cache write so close cannot race the fill.
        async with self._transaction() as connection:
            open_item = await connection.fetchval(
                "SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE", item_id,
            )
            if open_item is None:
                return None
            await self._write_cache(self.cache.set_item(item_id, result))
            return result

    async def create_task(self, item_id: int) -> int | None:
        # Both INSERTs are part of one PostgreSQL statement and transaction.
        async with acquire(self.db) as connection:
            return await connection.fetchval(
                """
                WITH existing_item AS (
                    SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
                ), task AS (
                    INSERT INTO moderation_results (item_id)
                    SELECT id FROM existing_item
                    RETURNING id, item_id, created_at
                )
                INSERT INTO outbox (event_id, topic, key, payload, created_at, trace_id)
                SELECT $2::uuid, $3, item_id::text, jsonb_build_object(
                    'event_id', $2::uuid, 'task_id', id, 'item_id', item_id, 'created_at', created_at
                ), created_at, $4
                FROM task
                RETURNING (payload->>'task_id')::integer
                """,
                item_id, uuid4(), REQUESTS_TOPIC, trace_id.get(),
            )

    async def get_result(self, task_id: int) -> ModerationResult | None:
        cached = await self._read_cache(self.cache.get_result(task_id))
        if cached is not None:
            return cached

        async with acquire(self.db) as connection:
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1
                """,
                task_id,
            )
        if row is None:
            return None
        result = ModerationResult(**dict(row))
        # Pending tasks may still change, so cache only terminal outcomes.
        if result.status == "pending":
            return result

        async with self._transaction() as connection:
            # Terminal outcomes are immutable. Lock the row to serialize the fill with close.
            exists = await connection.fetchval(
                "SELECT id FROM moderation_results WHERE id = $1 FOR SHARE", task_id,
            )
            if exists is None:
                return None
            await self._write_cache(self.cache.set_result(result))
            return result

    async def close_item(self, item_id: int) -> bool:
        async with self._transaction() as connection:
            closed = await connection.fetchval(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id,
            )
            if closed is None:
                return False
            rows = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
            )
            # Invalidate before commit, while readers filling the cache still wait on the locks.
            try:
                await self.cache.delete(item_id, [row["id"] for row in rows])
            except (RedisError, OSError):
                metrics.cache.labels("error").inc()
                logger.warning("Cache invalidation failed, switching key prefix", exc_info=True)
                self.cache.prefix = self.cache.new_prefix()
            return True
