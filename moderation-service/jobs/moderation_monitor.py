import asyncio
import json
from datetime import datetime, timezone

import asyncpg

from clients.postgres.pool import acquire, create_pool
from observability.tracing import configure_logging, trace, trace_id
from services.audit import LOG_DIR

MONITOR_LOG = LOG_DIR / "moderation_monitor.log"
LOCK_FILE = LOG_DIR / "moderation_monitor.lock"
ALERT_AGE_SECONDS = 600


async def collect_metrics() -> dict:
    pool = await create_pool()
    try:
        async with acquire(pool) as connection:
            row = await connection.fetchrow(
                """
                SELECT pending_count, oldest_pending_age_seconds,
                       unpublished_count, oldest_unpublished_age_seconds, failed_last_hour
                FROM (
                    SELECT count(*) AS pending_count,
                           extract(epoch FROM now() - min(created_at))::double precision
                               AS oldest_pending_age_seconds
                    FROM moderation_results WHERE status = 'pending'
                ) AS pending
                CROSS JOIN (
                    SELECT count(*) AS unpublished_count,
                           extract(epoch FROM now() - min(created_at))::double precision
                               AS oldest_unpublished_age_seconds
                    FROM outbox WHERE published_at IS NULL
                ) AS unpublished
                CROSS JOIN (
                    SELECT count(*) AS failed_last_hour
                    FROM moderation_results
                    WHERE status = 'failed' AND processed_at >= now() - interval '1 hour'
                ) AS failed
                """
            )
    finally:
        await pool.close()
    metrics = dict(row)
    metrics["alert"] = (metrics["oldest_pending_age_seconds"] or 0) > ALERT_AGE_SECONDS
    return metrics


async def run() -> None:
    import fcntl

    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        entry = {"trace_id": trace_id.get(), "timestamp": datetime.now(timezone.utc).isoformat()}
        try:
            entry.update(ok=True, **await collect_metrics())
        except (OSError, asyncpg.PostgresError, ValueError) as exc:
            entry.update(ok=False, error=str(exc) or type(exc).__name__)
        with MONITOR_LOG.open("a", encoding="utf-8") as log:
            log.write(json.dumps(entry) + "\n")


if __name__ == "__main__":
    configure_logging()
    with trace(None):
        asyncio.run(run())
