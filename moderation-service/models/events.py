from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict

from models.schemas import PositiveId

REQUESTS_TOPIC = "moderation.requests"
DLQ_TOPIC = "moderation.requests.dlq"


class ModerationEvent(BaseModel):
    model_config = ConfigDict(strict=True)

    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId
    created_at: AwareDatetime
