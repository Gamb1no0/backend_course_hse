from collections.abc import Iterable
from uuid import uuid4

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from models.schemas import ModerationResult
from settings import Settings

# Five minutes covers repeated reads and keeps entries for inactive items short-lived.
# Closing an item invalidates its entries immediately.
PREDICTION_TTL_SECONDS = Settings.from_env().cache_ttl


def create_redis(url: str | None = None) -> Redis:
    return Redis.from_url(
        url or Settings.from_env().redis_url,
        decode_responses=True,
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )


class PredictionCache:
    def __init__(
        self,
        redis: Redis,
        *,
        prefix: str | None = None,
        ttl_seconds: int = PREDICTION_TTL_SECONDS,
    ):
        self.redis = redis
        self.prefix = prefix or self.new_prefix()
        self.ttl_seconds = ttl_seconds

    @staticmethod
    def new_prefix() -> str:
        # Single API process. Never reuse keys whose invalidation may have failed.
        return f"moderation:predictions:{uuid4().hex}"

    def _item_key(self, item_id: int) -> str:
        return f"{self.prefix}:item:{item_id}"

    def _task_key(self, task_id: int) -> str:
        return f"{self.prefix}:task:{task_id}"

    async def get_item(self, item_id: int) -> bool | None:
        value = await self.redis.get(self._item_key(item_id))
        return {"true": True, "false": False}.get(value)

    async def set_item(self, item_id: int, result: bool) -> None:
        await self.redis.set(
            self._item_key(item_id),
            "true" if result else "false",
            ex=self.ttl_seconds,
        )

    async def get_result(self, task_id: int) -> ModerationResult | None:
        value = await self.redis.get(self._task_key(task_id))
        return ModerationResult.model_validate_json(value) if value is not None else None

    async def set_result(self, result: ModerationResult) -> None:
        await self.redis.set(
            self._task_key(result.task_id),
            result.model_dump_json(),
            ex=self.ttl_seconds,
        )

    async def delete(self, item_id: int, task_ids: Iterable[int]) -> None:
        await self.redis.delete(self._item_key(item_id), *(self._task_key(task_id) for task_id in task_ids))
