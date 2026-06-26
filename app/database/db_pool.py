import asyncpg

pool: asyncpg.Pool | None = None


async def create_pool(database_url: str) -> None:
    global pool

    pool = await asyncpg.create_pool(
        dsn=database_url,
        min_size=10,
        max_size=100,
    )


async def close_pool() -> None:
    global pool

    if pool is not None:
        await pool.close()