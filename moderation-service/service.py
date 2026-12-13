from asyncio import sleep
from random import uniform

import repository


class ItemNotFoundError(Exception):
    """The requested advertisement is unavailable for this operation."""


def predict(is_verified_seller: bool, images_qty: int) -> bool:
    """True means the advertisement passes moderation."""
    return is_verified_seller or images_qty >= repository.get_min_images()


async def predict_with_delay(is_verified_seller: bool, images_qty: int) -> bool:
    await sleep(uniform(0.1, 6.0))
    return predict(is_verified_seller, images_qty)


async def simple_predict(item_id: int, items: repository.ItemsRepository) -> bool:
    data = await items.get_prediction_data(item_id)
    if data is None:
        raise ItemNotFoundError(item_id)
    return await predict_with_delay(data.is_verified_seller, data.images_qty)
