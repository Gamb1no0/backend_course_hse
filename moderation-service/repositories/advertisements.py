import asyncpg

from clients.postgres.features import get_prediction_data
from models.schemas import Item, ItemCreate, PredictRequest


class ItemsRepository:
    def __init__(self, db: asyncpg.Pool | asyncpg.Connection):
        self.db = db

    async def create(self, data: ItemCreate) -> Item:
        row = await self.db.fetchrow(
            """
            INSERT INTO advertisements (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, seller_id, name, description, category, images_qty, is_closed
            """,
            data.seller_id,
            data.name,
            data.description,
            data.category,
            data.images_qty,
        )
        return Item(**dict(row))

    async def get_by_id(self, item_id: int) -> Item | None:
        row = await self.db.fetchrow(
            """
            SELECT id, seller_id, name, description, category, images_qty, is_closed
            FROM advertisements WHERE id = $1
            """,
            item_id,
        )
        return Item(**dict(row)) if row is not None else None

    async def get_prediction_data(self, item_id: int) -> PredictRequest | None:
        return await get_prediction_data(self.db, item_id)
