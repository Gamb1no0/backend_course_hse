import asyncio
import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

from clients.postgres.pool import TRANSIENT_DATABASE_ERRORS, acquire
from observability.middleware import RequestMetrics
from observability.tracing import trace
from routes.dependencies import lifespan
from routes.moderation import router
from services import model as service

app = FastAPI(title="Advertisement moderation", lifespan=lifespan)
app.add_middleware(RequestMetrics)
app.include_router(router)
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
        {"detail": f"{exc}. Try /async_predict."},
        status_code=503,
        headers={"Retry-After": "1"} if isinstance(exc, service.ModelBusy) else None,
    )


async def database_unavailable(request: Request, exc: Exception):
    return JSONResponse({"detail": "PostgreSQL unavailable"}, status_code=503)


for error in TRANSIENT_DATABASE_ERRORS:
    app.add_exception_handler(error, database_unavailable)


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
