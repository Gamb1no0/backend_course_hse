"""Connection settings. Environment is read when a client is created."""

import os
from dataclasses import dataclass

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
DEFAULT_REDIS_URL = "redis://127.0.0.1:6379/0"


@dataclass(frozen=True)
class Settings:
    database_url: str
    redis_url: str
    brokers: str
    group: str
    acquire_timeout: float
    cache_ttl: int

    @classmethod
    def from_env(cls):
        config = cls(
            database_url=os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL),
            redis_url=os.getenv("REDIS_URL", DEFAULT_REDIS_URL),
            brokers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            group=os.getenv("KAFKA_GROUP_ID", "moderation-worker"),
            acquire_timeout=float(os.getenv("DB_ACQUIRE_TIMEOUT_S", "0.25")),
            cache_ttl=int(os.getenv("CACHE_TTL_SECONDS", "300")),
        )
        if not (0 < config.acquire_timeout <= 60 and config.cache_ttl > 0):
            raise ValueError("Invalid database timeout or cache TTL")
        return config
