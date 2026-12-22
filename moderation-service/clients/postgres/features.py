import asyncpg

from clients.postgres.pool import acquire
from models.schemas import PredictRequest


async def get_prediction_data(db: asyncpg.Pool | asyncpg.Connection, item_id: int) -> PredictRequest | None:
    async with acquire(db) as connection:
        row = await connection.fetchrow(
            """
            SELECT i.id AS item_id, i.seller_id, u.is_verified AS is_verified_seller,
                   i.name, i.description, i.category, i.images_qty
            FROM advertisements AS i
            JOIN users AS u ON u.id = i.seller_id
            WHERE i.id = $1 AND NOT i.is_closed
            """,
            item_id,
        )
    return PredictRequest(**dict(row)) if row is not None else None
