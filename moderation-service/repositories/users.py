import asyncpg

from models.schemas import User, UserCreate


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
            data.first_name,
            data.last_name,
            data.is_verified,
            data.violations_qty,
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
