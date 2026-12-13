from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field


# PostgreSQL INTEGER identity values are positive signed 32-bit integers.
PositiveId = Annotated[int, Field(gt=0, le=2_147_483_647)]


class PredictRequest(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int
    is_verified_seller: bool
    item_id: int
    name: str
    description: str
    category: int
    images_qty: int = Field(ge=0)


class SimplePredictRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: PositiveId


class ModerationAccepted(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None


class UserCreate(BaseModel):
    model_config = ConfigDict(strict=True)

    first_name: str
    last_name: str
    is_verified: bool = False
    violations_qty: int = Field(default=0, ge=0, le=2_147_483_647)


class User(UserCreate):
    id: int


class ItemCreate(BaseModel):
    model_config = ConfigDict(strict=True)

    seller_id: int = Field(gt=0, le=2_147_483_647)
    name: str
    description: str
    category: int = Field(ge=-2_147_483_648, le=2_147_483_647)
    images_qty: int = Field(default=0, ge=0, le=2_147_483_647)


class Item(ItemCreate):
    id: int
    is_closed: bool
