"""Persistence and lock boundaries for moderation. No dependency on Redis."""

from contextlib import asynccontextmanager
from uuid import uuid4

import asyncpg

from clients.postgres.features import get_prediction_data
from clients.postgres.pool import acquire
from models.events import REQUESTS_TOPIC
from models.schemas import ModerationResult, PredictRequest
from observability.tracing import trace_id


class PostgresModerationStorage:
    def __init__(self, db: asyncpg.Pool | asyncpg.Connection):
        self.db = db

    async def get_prediction_data(self, item_id: int) -> PredictRequest | None:
        return await get_prediction_data(self.db, item_id)

    @asynccontextmanager
    async def _transaction(self):
        async with acquire(self.db) as connection, connection.transaction():
            yield connection

    @asynccontextmanager
    async def lock_open_item(self, item_id: int):
        async with self._transaction() as connection:
            yield (
                await connection.fetchval(
                    "SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE",
                    item_id,
                )
                is not None
            )

    @asynccontextmanager
    async def lock_result(self, task_id: int):
        async with self._transaction() as connection:
            yield (
                await connection.fetchval(
                    "SELECT id FROM moderation_results WHERE id = $1 FOR SHARE",
                    task_id,
                )
                is not None
            )

    async def create_task(self, item_id: int) -> int | None:
        # Both INSERTs are part of one PostgreSQL statement and transaction.
        async with acquire(self.db) as connection:
            return await connection.fetchval(
                """
                WITH existing_item AS (
                    SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE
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
                item_id,
                uuid4(),
                REQUESTS_TOPIC,
                trace_id.get(),
            )

    async def get_result(self, task_id: int) -> ModerationResult | None:
        async with acquire(self.db) as connection:
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results WHERE id = $1
                """,
                task_id,
            )
        return ModerationResult(**dict(row)) if row else None

    @asynccontextmanager
    async def close_item(self, item_id: int):
        """Keep the rows locked until the caller has invalidated cached outcomes."""
        async with self._transaction() as connection:
            closed = await connection.fetchval(
                "UPDATE advertisements SET is_closed = TRUE WHERE id = $1 RETURNING id",
                item_id,
            )
            if closed is None:
                yield None
                return
            rows = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id",
                item_id,
            )
            yield [row["id"] for row in rows]
