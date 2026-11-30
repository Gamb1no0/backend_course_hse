import logging
from typing import Annotated

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

import service
from database import get_items_repository, lifespan
from repository import ItemsRepository
from schemas import PredictRequest, SimplePredictRequest

app = FastAPI(title="Advertisement moderation", lifespan=lifespan)
logger = logging.getLogger(__name__)


@app.exception_handler(service.ItemNotFoundError)
async def item_not_found(request: Request, exc: service.ItemNotFoundError):
    return JSONResponse(status_code=404, content={"detail": "Item not found"})


@app.exception_handler(RequestValidationError)
async def invalid_request(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=400,
        content={"detail": "Invalid request data"},
    )


@app.exception_handler(Exception)
async def unexpected_error(request: Request, exc: Exception):
    logger.error("Moderation failed", exc_info=(type(exc), exc, exc.__traceback__))
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )


@app.post(
    "/predict",
    description="True means the advertisement passes moderation; false means it fails.",
    responses={
        400: {"description": "Invalid request data"},
        500: {"description": "Internal server error"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
def predict_handler(data: PredictRequest) -> bool:
    return service.predict(data.is_verified_seller, data.images_qty)


@app.post(
    "/simple_predict",
    description="Predict by item_id. True means the advertisement passes moderation.",
    responses={
        400: {"description": "Invalid request data"},
        404: {"description": "Item not found"},
        500: {"description": "Internal server error"},
        "4XX": {"description": "Client error; request validation errors return 400"},
    },
)
async def simple_predict_handler(
    data: SimplePredictRequest,
    items: Annotated[ItemsRepository, Depends(get_items_repository)],
) -> bool:
    return await service.simple_predict(data.item_id, items)
