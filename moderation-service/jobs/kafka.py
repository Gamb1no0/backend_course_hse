import os

from aiokafka import AIOKafkaProducer


def bootstrap_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def create_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers(),
        acks="all",
        request_timeout_ms=5_000,
    )
