"""Create new fixtures without relying on or resetting existing sequences."""

import argparse
import asyncio
import json
import os
from pathlib import Path

from clients.postgres.pool import create_pool


async def seed(count: int):
    async with await create_pool() as pool:
        async with pool.acquire(timeout=2) as connection, connection.transaction():
            seller = await connection.fetchval(
                "INSERT INTO users (first_name, last_name) VALUES ('Test', 'Seller') RETURNING id"
            )
            rows = await connection.fetch(
                """
                INSERT INTO advertisements (seller_id, name, description, category, images_qty)
                SELECT $1, 'Load item ' || n, '', 7, n % 2 FROM generate_series(1, $2::integer) n
                RETURNING id
                """,
                seller,
                count,
            )
    path = Path(os.getenv("ITEMS_PATH", Path(__file__).resolve().parents[1] / "load" / "items.json"))
    path.write_text(json.dumps([row["id"] for row in rows]), encoding="utf-8")
    print(f"Saved {len(rows)} item IDs to {path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    args = parser.parse_args()
    if args.count <= 0:
        parser.error("--count must be positive")
    asyncio.run(seed(args.count))
