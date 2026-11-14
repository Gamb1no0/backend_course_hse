"""Local source of moderation rules. No database is required by this task."""

RULES = {"min_images": 1}


def get_min_images() -> int:
    return RULES["min_images"]
