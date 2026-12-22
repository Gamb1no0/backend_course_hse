"""Idempotently prepare both moderation topics before the relay starts."""

import asyncio
import logging

from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import KafkaError, TopicAlreadyExistsError, for_code

from clients.kafka.broker import bootstrap_servers
from models.events import DLQ_TOPIC, REQUESTS_TOPIC
from observability.tracing import configure_logging, trace

TOPICS = {REQUESTS_TOPIC: 3, DLQ_TOPIC: 1}


async def ensure_topics():
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap_servers(), request_timeout_ms=5000)
    try:
        await admin.start()
        result = await admin.create_topics([NewTopic(name, count, 1) for name, count in TOPICS.items()])
        for name, code, *detail in result.topic_errors:
            if code and code != TopicAlreadyExistsError.errno:
                raise for_code(code)(name, *detail)
        metadata = await admin.describe_topics(list(TOPICS))
        for topic in metadata:
            name = topic["topic"]
            if topic["error_code"]:
                raise for_code(topic["error_code"])(name)
            count = len(topic["partitions"])
            if count != TOPICS[name]:
                raise RuntimeError(f"{name}: expected {TOPICS[name]} partitions, found {count}")
            logging.info("Topic %s ready (%d partitions)", name, count)
    finally:
        await admin.close()


async def main():
    for attempt in range(10):
        try:
            return await ensure_topics()
        except (KafkaError, TimeoutError) as error:
            if attempt == 9:
                raise
            logging.warning("Waiting for Kafka: %s", error)
            await asyncio.sleep(2)


if __name__ == "__main__":
    configure_logging()
    with trace(None):
        asyncio.run(main())
