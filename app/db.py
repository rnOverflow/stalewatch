import asyncpg

SCHEMA = """
DROP TABLE IF EXISTS items, outbox;
CREATE TABLE items (key int PRIMARY KEY, value text, version int, updated_at timestamptz);
CREATE TABLE outbox (id bigserial PRIMARY KEY, key int, version int);
INSERT INTO items SELECT k, 'item-' || k, 1, clock_timestamp() FROM generate_series(0, 99) AS k;
"""


class Db:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool = None

    async def connect(self):
        self.pool = await asyncpg.create_pool(self.dsn)

    async def reset(self):
        async with self.pool.acquire() as con, con.transaction():
            await con.execute(SCHEMA)

    async def get(self, key: int) -> tuple[int, str]:
        row = await self.pool.fetchrow("SELECT version, value FROM items WHERE key = $1", key)
        return row["version"], row["value"]

    async def write(self, key: int, value: str, outbox: bool) -> int:
        async with self.pool.acquire() as con, con.transaction():
            version = await con.fetchval(
                "UPDATE items SET value = $2, version = version + 1, updated_at = clock_timestamp() "
                "WHERE key = $1 RETURNING version",
                key, value,
            )
            if outbox:
                await con.execute("INSERT INTO outbox (key, version) VALUES ($1, $2)", key, version)
        return version

    async def all_items(self) -> dict[int, tuple[int, float]]:
        # The acquire timeout also bounds the release. Without it, a cancelled query on an
        # unresponsive server waits forever for Postgres to acknowledge the cancel.
        async with self.pool.acquire(timeout=1.0) as con:
            rows = await con.fetch(
                "SELECT key, version, extract(epoch FROM clock_timestamp() - updated_at)::float8 AS age FROM items"
            )
        return {r["key"]: (r["version"], r["age"]) for r in rows}

    async def pending(self) -> list[tuple[int, int, int]]:
        rows = await self.pool.fetch("SELECT id, key, version FROM outbox ORDER BY id")
        return [tuple(r) for r in rows]

    async def ack(self, id: int):
        await self.pool.execute("DELETE FROM outbox WHERE id = $1", id)

    async def close(self):
        await self.pool.close()
