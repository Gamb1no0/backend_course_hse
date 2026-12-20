"""Moderation rules and parameterized PostgreSQL queries."""

import asyncpg

from connections import acquire
from schemas import Item, ItemCreate, PredictRequest, User, UserCreate

RULES = {"min_images": 1}


def get_min_images() -> int:
    return RULES["min_images"]


class UsersRepository:
    def __init__(self, db: asyncpg.Pool | asyncpg.Connection):
        self.db = db

    async def create(self, data: UserCreate) -> User:
        row = await self.db.fetchrow(
            """
            INSERT INTO users (first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4)
            RETURNING id, first_name, last_name, is_verified, violations_qty
            """,
            data.first_name, data.last_name, data.is_verified, data.violations_qty,
        )
        return User(**dict(row))

    async def get_by_id(self, user_id: int) -> User | None:
        row = await self.db.fetchrow(
            """
            SELECT id, first_name, last_name, is_verified, violations_qty
            FROM users WHERE id = $1
            """,
            user_id,
        )
        return User(**dict(row)) if row is not None else None


class ItemsRepository:
    def __init__(self, db: asyncpg.Pool | asyncpg.Connection):
        self.db = db

    async def create(self, data: ItemCreate) -> Item:
        row = await self.db.fetchrow(
            """
            INSERT INTO items (seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, seller_id, name, description, category, images_qty, is_closed
            """,
            data.seller_id, data.name, data.description, data.category, data.images_qty,
        )
        return Item(**dict(row))

    async def get_by_id(self, item_id: int) -> Item | None:
        row = await self.db.fetchrow(
            """
            SELECT id, seller_id, name, description, category, images_qty, is_closed
            FROM items WHERE id = $1
            """,
            item_id,
        )
        return Item(**dict(row)) if row is not None else None

    async def get_prediction_data(self, item_id: int) -> PredictRequest | None:
        async with acquire(self.db) as connection:
            row = await connection.fetchrow(
                """
                SELECT i.id AS item_id, i.seller_id, u.is_verified AS is_verified_seller,
                       i.name, i.description, i.category, i.images_qty
                FROM items AS i
                JOIN users AS u ON u.id = i.seller_id
                WHERE i.id = $1 AND NOT i.is_closed
                """,
                item_id,
            )
        return PredictRequest(**dict(row)) if row is not None else None
