from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from models.events import REQUESTS_TOPIC
from settings import Settings


def bootstrap_servers() -> str:
    return Settings.from_env().brokers


def create_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers(),
        acks="all",
        request_timeout_ms=5_000,
    )


def create_consumer() -> AIOKafkaConsumer:
    settings = Settings.from_env()
    return AIOKafkaConsumer(
        REQUESTS_TOPIC,
        bootstrap_servers=settings.brokers,
        group_id=settings.group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=10_000,
    )
