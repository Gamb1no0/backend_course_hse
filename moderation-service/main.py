import asyncio
import logging
from typing import Annotated

from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import BeforeValidator
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

import audit
import service
from connections import PoolTimeout, acquire
from database import TRANSIENT_DATABASE_ERRORS, get_moderation_repository, lifespan
from middleware import RequestMetrics
from tracing import trace
from moderation import ModerationRepository
from schemas import ModerationAccepted, ModerationResult, PositiveId, PredictRequest, SimplePredictRequest

app = FastAPI(title="Advertisement moderation", lifespan=lifespan)
app.add_middleware(RequestMetrics)
logger = logging.getLogger(__name__)


@app.get("/metrics", response_class=Response)
async def metrics_endpoint():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(0.5):
            async with acquire(request.app.state.pool) as connection:
                await connection.fetchval("SELECT 1", timeout=0.25)
    except Exception:
        logger.warning("PostgreSQL readiness check failed", exc_info=True)
        return JSONResponse({"status": "unavailable", "dependency": "postgresql"}, status_code=503)
    try:
        async with asyncio.timeout(0.3):
            await request.app.state.prediction_cache.redis.ping()
    except (RedisError, OSError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.exception_handler(service.ModelError)
async def model_error(request: Request, exc: service.ModelError):
    return JSONResponse(
        {"detail": f"{exc}. Try /async_predict."}, status_code=503,
        headers={"Retry-After": "1"} if isinstance(exc, service.ModelBusy) else None,
    )


async def database_unavailable(request: Request, exc: Exception):
    return JSONResponse({"detail": "PostgreSQL unavailable"}, status_code=503)


for error in (*TRANSIENT_DATABASE_ERRORS, PoolTimeout):
    app.add_exception_handler(error, database_unavailable)



def parse_path_id(value: str) -> int:
    if not value.isascii() or not value.isdecimal() or len(value) > 10:
        raise ValueError("Expected a positive integer ID")
    return int(value)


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
    with trace(request.state.trace_id):
        logger.error("Moderation failed", exc_info=(type(exc), exc, exc.__traceback__))
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
        headers={"X-Request-ID": request.state.trace_id},
    )


@app.post(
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


@app.post(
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
    result = await moderation.get_prediction(data.item_id, service.predict_with_delay)
    if result is None:
        raise service.ItemNotFoundError(data.item_id)
    background_tasks.add_task(audit.log_prediction, data.item_id, result, "/simple_predict")
    return result


@app.post(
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
    if not await moderation.close_item(data.item_id):
        raise service.ItemNotFoundError(data.item_id)


@app.post(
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
    task_id = await moderation.create_task(data.item_id)
    if task_id is None:
        raise service.ItemNotFoundError(data.item_id)
    logger.info("Queued task %s", task_id)
    return ModerationAccepted(task_id=task_id)


@app.get(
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
