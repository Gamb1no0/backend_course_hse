import asyncio
import os
from asyncio import sleep
from random import random, uniform

from observability import metrics
from repositories.advertisements import ItemsRepository

MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.05"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "0.3"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "32"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))

if not (
    0 <= MODEL_DELAY_MIN_S <= MODEL_DELAY_MAX_S
    and 0 <= MODEL_FAILURE_RATE <= 1
    and MODEL_TIMEOUT_S > 0
    and MODEL_MAX_CONCURRENCY >= 0
    and MODEL_QUEUE_TIMEOUT_S > 0
):
    raise ValueError("Invalid model configuration")

slots = asyncio.Semaphore(MODEL_MAX_CONCURRENCY) if MODEL_MAX_CONCURRENCY else None


class ModelError(Exception):
    """Model inference failed."""


class ModelTimeout(ModelError):
    """Model inference exceeded the deadline."""


class ModelBusy(ModelError):
    """The synchronous inference queue is full."""


class ItemNotFoundError(Exception):
    """The requested advertisement is unavailable for this operation."""


RULES = {"min_images": 1}


def get_min_images() -> int:
    return RULES["min_images"]


def predict(is_verified_seller: bool, images_qty: int) -> bool:
    """True means the advertisement passes moderation."""
    return is_verified_seller or images_qty >= get_min_images()


async def run_model(is_verified_seller: bool, images_qty: int) -> bool:
    with metrics.model_in_flight.track_inprogress(), metrics.model_duration.time():
        try:
            async with asyncio.timeout(MODEL_TIMEOUT_S):
                await sleep(uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S))
                if random() < MODEL_FAILURE_RATE:
                    raise ModelError("Injected model failure")
                passed = predict(is_verified_seller, images_qty)
        except TimeoutError as exc:
            metrics.predictions.labels("timeout").inc()
            raise ModelTimeout("Model timed out") from exc
        except Exception:
            metrics.predictions.labels("error").inc()
            raise
        metrics.predictions.labels("ok" if passed else "violation").inc()
        return passed


async def predict_with_delay(is_verified_seller: bool, images_qty: int) -> bool:
    if slots is None:
        return await run_model(is_verified_seller, images_qty)
    try:
        async with asyncio.timeout(MODEL_QUEUE_TIMEOUT_S):
            await slots.acquire()
    except TimeoutError as exc:
        metrics.rejected.inc()
        raise ModelBusy("Model busy") from exc
    try:
        return await run_model(is_verified_seller, images_qty)
    finally:
        slots.release()


async def simple_predict(item_id: int, items: ItemsRepository) -> bool:
    data = await items.get_prediction_data(item_id)
    if data is None:
        raise ItemNotFoundError(item_id)
    return await run_model(data.is_verified_seller, data.images_qty)
