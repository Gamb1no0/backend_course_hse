import repository


def predict(is_verified_seller: bool, images_qty: int) -> bool:
    """True means the advertisement passes moderation."""
    return is_verified_seller or images_qty >= repository.get_min_images()
