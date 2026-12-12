from uuid import UUID, uuid4

import asyncpg
from pydantic import AwareDatetime, BaseModel, ConfigDict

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
    def __init__(self, db: asyncpg.Pool | asyncpg.Connection):
        self.db = db

    async def create_task(self, item_id: int) -> int | None:
        # Both INSERTs are part of one PostgreSQL statement and transaction.
        return await self.db.fetchval(
            """
            WITH existing_item AS (
                SELECT id FROM items WHERE id = $1 FOR KEY SHARE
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
        row = await self.db.fetchrow(
            """
            SELECT id AS task_id, status, is_violation, error_message
            FROM moderation_results WHERE id = $1
            """,
            task_id,
        )
        return ModerationResult(**dict(row)) if row is not None else None
