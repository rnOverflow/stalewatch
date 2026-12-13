import asyncio

import asyncpg

# A frozen server makes operations fail rather than hang.
TIMEOUT = 1.0  # connect and acquire; the acquire timeout also bounds the release
QUERY_TIMEOUT = 2.0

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
        self.pool = await asyncpg.create_pool(self.dsn, timeout=TIMEOUT, command_timeout=QUERY_TIMEOUT)

    def _acquire(self):
        if self.pool is None:
            raise ConnectionError("not connected to Postgres")
        return self.pool.acquire(timeout=TIMEOUT)

    # No explicit transactions: rolling one back after a timeout waits, unbounded, for a
    # frozen server to acknowledge the cancel. Each statement below is atomic by itself.

    async def reset(self):
        if self.pool is None:  # Postgres was down at startup
            await self.connect()
        async with self._acquire() as con:
            # Sent as one message, which Postgres runs as one transaction.
            await con.execute(SCHEMA)

    async def get(self, key: int) -> tuple[int, str]:
        async with self._acquire() as con:
            row = await con.fetchrow("SELECT version, value FROM items WHERE key = $1", key)
        return row["version"], row["value"]

    async def write(self, key: int, value: str, outbox: bool) -> int:
        async with self._acquire() as con:
            return await con.fetchval(
                "WITH updated AS ("
                "UPDATE items SET value = $2, version = version + 1, updated_at = clock_timestamp() "
                "WHERE key = $1 RETURNING key, version), "
                "queued AS (INSERT INTO outbox (key, version) SELECT key, version FROM updated WHERE $3) "
                "SELECT version FROM updated",
                key, value, outbox,
            )

    async def all_items(self) -> dict[int, tuple[int, float]]:
        async with self._acquire() as con:
            rows = await con.fetch(
                "SELECT key, version, extract(epoch FROM clock_timestamp() - updated_at)::float8 AS age FROM items"
            )
        return {r["key"]: (r["version"], r["age"]) for r in rows}

    async def pending(self) -> list[tuple[int, int, int]]:
        async with self._acquire() as con:
            rows = await con.fetch("SELECT id, key, version FROM outbox ORDER BY id")
        return [tuple(r) for r in rows]

    async def ack(self, id: int):
        async with self._acquire() as con:
            await con.execute("DELETE FROM outbox WHERE id = $1", id)

    async def close(self):
        if self.pool is None:
            return
        try:
            await asyncio.wait_for(self.pool.close(), TIMEOUT)
        except TimeoutError:
            pass  # asyncpg terminates the pool when close() is cancelled
