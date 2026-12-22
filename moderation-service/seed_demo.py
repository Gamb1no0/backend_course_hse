"""Create two sample advertisements and print their generated identifiers."""

import asyncio

from clients.postgres.pool import create_pool
from models.schemas import ItemCreate, UserCreate
from repositories.advertisements import ItemsRepository
from repositories.users import UsersRepository


async def main():
    pool = await create_pool()
    try:
        async with pool.acquire() as connection, connection.transaction():
            users = UsersRepository(connection)
            items = ItemsRepository(connection)
            user = await users.create(UserCreate(first_name="Demo", last_name="Seller"))
            for images in (0, 1):
                item = await items.create(
                    ItemCreate(
                        seller_id=user.id,
                        name="Bicycle",
                        description="Used city bicycle",
                        category=7,
                        images_qty=images,
                    )
                )
                print(f"item_id={item.id}, images_qty={images}, expected={images > 0}")
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
