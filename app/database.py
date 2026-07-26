
import os
import asyncpg

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:Pr%40gy%401234@localhost:5432/orders_db"
)

pool: asyncpg.Pool | None = None
listener_conn: asyncpg.Connection | None = None


async def init_pool() -> asyncpg.Pool:
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=10)
    return pool


async def close_pool() -> None:
    if pool is not None:
        await pool.close()


async def get_listener_connection() -> asyncpg.Connection:
    """Open the dedicated connection used solely for LISTEN."""
    global listener_conn
    listener_conn = await asyncpg.connect(DATABASE_URL)
    return listener_conn


async def close_listener_connection() -> None:
    if listener_conn is not None:
        await listener_conn.close()


async def fetch_all_orders() -> list[dict]:
    """Used only to give a freshly-connected client its initial snapshot.
    Everything after that arrives via push, not repeated fetches like this."""
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, customer_name, product_name, status, updated_at "
            "FROM orders ORDER BY id"
        )
        return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Plain write helpers for the REST endpoints below. None of these talk to
# WebSocket clients directly -- they just write to the table. The trigger
# defined in schema.sql is what turns each write into a NOTIFY; these
# functions would behave identically even if nothing were listening.
# ---------------------------------------------------------------------------

async def insert_order(customer_name: str, product_name: str, status: str) -> dict:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO orders (customer_name, product_name, status) "
            "VALUES ($1, $2, $3) "
            "RETURNING id, customer_name, product_name, status, updated_at",
            customer_name, product_name, status,
        )
        return dict(row)


async def update_order_status(order_id: int, status: str) -> dict | None:
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "UPDATE orders SET status = $1 WHERE id = $2 "
            "RETURNING id, customer_name, product_name, status, updated_at",
            status, order_id,
        )
        return dict(row) if row else None


async def delete_order(order_id: int) -> bool:
    async with pool.acquire() as conn:
        result = await conn.execute("DELETE FROM orders WHERE id = $1", order_id)
        return result.endswith("1")  # "DELETE 1" vs "DELETE 0"
