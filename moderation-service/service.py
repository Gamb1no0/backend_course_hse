import repository


class ItemNotFoundError(Exception):
    """The requested advertisement does not exist."""


def predict(is_verified_seller: bool, images_qty: int) -> bool:
    """True means the advertisement passes moderation."""
    return is_verified_seller or images_qty >= repository.get_min_images()


async def simple_predict(item_id: int, items: repository.ItemsRepository) -> bool:
    data = await items.get_prediction_data(item_id)
    if data is None:
        raise ItemNotFoundError(item_id)
    return predict(data.is_verified_seller, data.images_qty)
