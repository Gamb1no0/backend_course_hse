from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import UUID, uuid4

import asyncpg
from pydantic import AwareDatetime, BaseModel, ConfigDict

from prediction_cache import PredictionCache
from repository import ItemsRepository
from schemas import ModerationResult, PositiveId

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
        if isinstance(self.db, asyncpg.Pool):
            async with self.db.acquire() as connection, connection.transaction():
                yield connection
        else:
            async with self.db.transaction():
                yield self.db

    async def get_prediction(
        self, item_id: int, predict: Callable[[bool, int], Awaitable[bool]],
    ) -> bool | None:
        cached = await self.cache.get_item(item_id)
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
            await self.cache.set_item(item_id, result)
            return result

    async def create_task(self, item_id: int) -> int | None:
        # Both INSERTs are part of one PostgreSQL statement and transaction.
        return await self.db.fetchval(
            """
            WITH existing_item AS (
                SELECT id FROM items WHERE id = $1 AND NOT is_closed FOR SHARE
            ), task AS (
                INSERT INTO moderation_results (item_id)
                SELECT id FROM existing_item
                RETURNING id, item_id, created_at
            )
            INSERT INTO outbox (event_id, topic, key, payload, created_at)
            SELECT $2::uuid, $3, item_id::text, jsonb_build_object(
                'event_id', $2::uuid, 'task_id', id, 'item_id', item_id, 'created_at', created_at
            ), created_at
            FROM task
            RETURNING (payload->>'task_id')::integer
            """,
            item_id, uuid4(), REQUESTS_TOPIC,
        )

    async def get_result(self, task_id: int) -> ModerationResult | None:
        cached = await self.cache.get_result(task_id)
        if cached is not None:
            return cached

        row = await self.db.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """,
            task_id,
        )
        if row is None:
            return None
        result = ModerationResult(**dict(row))
        # Pending tasks can be read while the worker holds its row lock.
        if result.status == "pending":
            return result

        async with self._transaction() as connection:
            # Terminal outcomes are immutable. Lock the row to serialize the fill with close.
            exists = await connection.fetchval(
                "SELECT id FROM moderation_results WHERE id = $1 FOR SHARE", task_id,
            )
            if exists is None:
                return None
            await self.cache.set_result(result)
            return result

    async def close_item(self, item_id: int) -> bool:
        async with self._transaction() as connection:
            # The worker may hold the item lock for up to six seconds of inference.
            closed = await connection.fetchval(
                "UPDATE items SET is_closed = TRUE WHERE id = $1 RETURNING id", item_id, timeout=10,
            )
            if closed is None:
                return False
            rows = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id,
            )
            # Invalidate before commit, while readers filling the cache still wait on the locks.
            await self.cache.delete(item_id, [row["id"] for row in rows])
            return True
