"""Idempotent state changes for the consumer and the relay."""

from uuid import UUID

import asyncpg

from models.events import ModerationEvent


class EventStorage:
    def __init__(self, connection: asyncpg.Connection):
        self.connection = connection

    async def skipped(self, event: ModerationEvent) -> bool:
        return await self.connection.fetchval(
            """
            SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)
                OR EXISTS(SELECT 1 FROM advertisements WHERE id = $2 AND is_closed)
                OR EXISTS(SELECT 1 FROM moderation_results
                          WHERE id = $3 AND item_id = $2 AND status <> 'pending')
            """,
            event.event_id,
            event.item_id,
            event.task_id,
        )

    async def closed(self, item_id: int) -> bool:
        return await self.connection.fetchval(
            "SELECT is_closed FROM advertisements WHERE id = $1 FOR SHARE",
            item_id,
        )

    async def claim(self, event_id: UUID) -> bool:
        claimed = await self.connection.fetchval(
            """
            INSERT INTO processed_events (event_id)
            VALUES ($1) ON CONFLICT DO NOTHING RETURNING event_id
            """,
            event_id,
        )
        return claimed is not None

    async def complete(self, event: ModerationEvent, passed: bool) -> float | None:
        # Called inside the same transaction as claim. Match the lock order of close.
        if await self.closed(event.item_id):
            return None
        status = await self.connection.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1 AND item_id = $2 FOR UPDATE",
            event.task_id,
            event.item_id,
        )
        if status is None:
            raise UnknownTask(f"Unknown task or item mismatch for task {event.task_id}")
        if status != "pending":
            return None
        return await self.connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'completed', is_violation = $2, processed_at = clock_timestamp()
            WHERE id = $1
            RETURNING extract(epoch FROM processed_at - created_at)::float8
            """,
            event.task_id,
            not passed,
        )

    async def fail(self, task_id: int, item_id: int, reason: str) -> float | None:
        return await self.connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $3, processed_at = clock_timestamp()
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            RETURNING extract(epoch FROM processed_at - created_at)::float8
            """,
            task_id,
            item_id,
            reason,
        )

    async def backlog(self) -> asyncpg.Record:
        return await self.connection.fetchrow(
            """
            SELECT count(*) AS pending,
                   coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS age
            FROM outbox WHERE published_at IS NULL
            """
        )

    async def pending(self, limit: int):
        return await self.connection.fetch(
            """
            SELECT event_id, topic, key, payload::text AS payload, trace_id
            FROM outbox WHERE published_at IS NULL
            ORDER BY created_at, event_id LIMIT $1 FOR UPDATE SKIP LOCKED
            """,
            limit,
        )

    async def mark_published(self, event_id: UUID):
        await self.connection.execute(
            "UPDATE outbox SET published_at = clock_timestamp() WHERE event_id = $1", event_id
        )


class UnknownTask(Exception):
    """The event references a missing task or a different advertisement."""
