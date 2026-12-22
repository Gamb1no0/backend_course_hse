from uuid import uuid4

import asyncpg
import pytest

from jobs.outbox_cleanup import CLEANUP_LOCK_KEY, cleanup

pytestmark = pytest.mark.integration


async def test_cleanup_removes_only_expired_rows(connection):
    unpublished, recent, boundary, expired = [uuid4() for _ in range(4)]
    await connection.execute(
        """
        INSERT INTO outbox (event_id, topic, key, payload, published_at)
        VALUES
            ($1, 'moderation.requests', '1', '{}', NULL),
            ($2, 'moderation.requests', '1', '{}', now() - interval '15 hours'),
            ($3, 'moderation.requests', '1', '{}', now() - interval '24 hours'),
            ($4, 'moderation.requests', '1', '{}', now() - interval '25 hours')
        """,
        unpublished,
        recent,
        boundary,
        expired,
    )
    await connection.execute(
        """
        INSERT INTO processed_events (event_id, processed_at)
        VALUES ($1, now()), ($2, now() - interval '168 hours'), ($3, now() - interval '169 hours')
        """,
        recent,
        boundary,
        expired,
    )

    assert await cleanup(connection) is True
    assert {row["event_id"] for row in await connection.fetch("SELECT event_id FROM outbox")} == {
        unpublished,
        recent,
        boundary,
    }
    assert {row["event_id"] for row in await connection.fetch("SELECT event_id FROM processed_events")} == {
        recent,
        boundary,
    }


async def test_cleanup_skips_busy_lock_and_releases_it_after_success(connection, database_url):
    event_id = uuid4()
    await connection.execute(
        "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, now() - interval '8 days')",
        event_id,
    )
    other = await asyncpg.connect(database_url, timeout=5)
    try:
        assert await other.fetchval("SELECT pg_try_advisory_lock($1)", CLEANUP_LOCK_KEY)
        assert await cleanup(connection) is False
        assert await connection.fetchval("SELECT event_id FROM processed_events") == event_id
        assert await other.fetchval("SELECT pg_advisory_unlock($1)", CLEANUP_LOCK_KEY)

        assert await cleanup(connection) is True
        assert await connection.fetchval("SELECT event_id FROM processed_events") is None
        assert await other.fetchval("SELECT pg_try_advisory_lock($1)", CLEANUP_LOCK_KEY)
    finally:
        await other.close()
