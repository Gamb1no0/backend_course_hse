"""Use cases independent of HTTP and Kafka clients."""

import logging

from models.schemas import ModerationAccepted
from repositories.moderation import ModerationRepository
from services import model

logger = logging.getLogger(__name__)


async def by_id(repository: ModerationRepository, item_id: int) -> bool:
    result = await repository.get_prediction(item_id, model.predict_with_delay)
    if result is None:
        raise model.ItemNotFoundError(item_id)
    return result


async def enqueue(repository: ModerationRepository, item_id: int) -> ModerationAccepted:
    task_id = await repository.create_task(item_id)
    if task_id is None:
        raise model.ItemNotFoundError(item_id)
    logger.info("Queued task %s", task_id)
    return ModerationAccepted(task_id=task_id)


async def close(repository: ModerationRepository, item_id: int) -> None:
    if not await repository.close_item(item_id):
        raise model.ItemNotFoundError(item_id)
