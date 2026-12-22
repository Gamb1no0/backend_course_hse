from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException
from fastapi.responses import Response
from pydantic import BeforeValidator

from models.schemas import (
    ModerationAccepted,
    ModerationResult,
    PositiveId,
    PredictRequest,
    SimplePredictRequest,
)
from repositories.moderation import ModerationRepository
from routes.dependencies import get_moderation_repository
from services import audit, predictions
from services import model as service

router = APIRouter(tags=["Moderation"])


def parse_path_id(value: str) -> int:
    if not value.isascii() or not value.isdecimal() or len(value) > 10:
        raise ValueError("Expected a positive integer ID")
    return int(value)


@router.post(
    "/predict",
    description="True means the advertisement passes moderation; false means it fails.",
    responses={
        400: {"description": "Invalid request data"},
        500: {"description": "Internal server error"},
        503: {"description": "Model or database unavailable"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
async def predict_handler(data: PredictRequest, background_tasks: BackgroundTasks) -> bool:
    result = await service.predict_with_delay(data.is_verified_seller, data.images_qty)
    background_tasks.add_task(audit.log_prediction, data.item_id, result, "/predict")
    return result


@router.post(
    "/simple_predict",
    description="Predict by item_id. True means the advertisement passes moderation.",
    responses={
        400: {"description": "Invalid request data"},
        404: {"description": "Item not found"},
        500: {"description": "Internal server error"},
        503: {"description": "Model or database unavailable"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
async def simple_predict_handler(
    data: SimplePredictRequest,
    background_tasks: BackgroundTasks,
    moderation: Annotated[ModerationRepository, Depends(get_moderation_repository)],
) -> bool:
    result = await predictions.by_id(moderation, data.item_id)
    background_tasks.add_task(audit.log_prediction, data.item_id, result, "/simple_predict")
    return result


@router.post(
    "/close",
    status_code=204,
    response_class=Response,
    responses={
        400: {"description": "Invalid request data"},
        404: {"description": "Item not found"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
async def close_handler(
    data: SimplePredictRequest,
    moderation: Annotated[ModerationRepository, Depends(get_moderation_repository)],
) -> None:
    await predictions.close(moderation, data.item_id)


@router.post(
    "/async_predict",
    status_code=202,
    responses={
        400: {"description": "Invalid request data"},
        404: {"description": "Item not found"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
async def async_predict_handler(
    data: SimplePredictRequest,
    moderation: Annotated[ModerationRepository, Depends(get_moderation_repository)],
) -> ModerationAccepted:
    return await predictions.enqueue(moderation, data.item_id)


@router.get(
    "/moderation_result/{task_id}",
    responses={
        400: {"description": "Invalid request data"},
        404: {"description": "Task not found"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
async def moderation_result_handler(
    task_id: Annotated[PositiveId, BeforeValidator(parse_path_id)],
    moderation: Annotated[ModerationRepository, Depends(get_moderation_repository)],
) -> ModerationResult:
    result = await moderation.get_result(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Task not found")
    return result
