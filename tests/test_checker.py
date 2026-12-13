import asyncio
from urllib.parse import urlsplit

from app.cache import Cache
from app.checker import check
from app.db import Db


async def test_old_version_after_grace_is_stale(db, cache):
    await cache.set(1, {"v": 1, "value": "item-1"})
    await db.write(1, "new", outbox=False)
    await asyncio.sleep(0.05)  # older than the round trips that check() discounts
    assert await check(db, cache, grace=0) == [1]


async def test_fresh_write_not_reported(db, cache):
    await cache.set(1, {"v": 1, "value": "item-1"})
    await db.write(1, "new", outbox=False)
    assert await check(db, cache) == []


async def test_write_during_slow_check_not_reported(db, cache):
    class SlowCache:
        async def get(self, key):
            entry = await cache.get(key)
            if key == 2:  # key 1 has been read, the database has not
                await db.write(1, "new", outbox=False)
                await asyncio.sleep(0.5)
            return entry

    await cache.set(1, {"v": 1, "value": "item-1"})
    assert await check(db, SlowCache(), grace=0.2) == []


async def test_missing_and_tombstone_consistent(db, cache):
    await db.write(1, "new", outbox=False)
    assert await check(db, cache, grace=0) == []
    await cache.set(1, {"v": 1, "tomb": True})
    assert await check(db, cache, grace=0) == []


async def test_unreachable_redis_returns_none(db):
    dead = Cache("redis://localhost:1")
    assert await check(db, dead) is None
    await dead.close()


class FreezableProxy:
    """TCP proxy to Postgres that can stop forwarding while keeping every socket open."""

    def __init__(self, host: str, port: int):
        self.upstream = host, port
        self.frozen = False
        self.writers = []

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def _serve(self, reader, writer):
        up_reader, up_writer = await asyncio.open_connection(*self.upstream)
        self.writers += [writer, up_writer]
        await asyncio.gather(self._pipe(reader, up_writer), self._pipe(up_reader, writer))

    async def _pipe(self, reader, writer):
        try:
            while data := await reader.read(65536):
                if not self.frozen:
                    writer.write(data)
        except OSError:
            pass
        writer.close()

    def close(self):
        self.server.close()
        for writer in self.writers:
            writer.transport.abort()


async def test_frozen_postgres_returns_none_in_time(db, cache):
    url = urlsplit(db.dsn)
    proxy = FreezableProxy(url.hostname, url.port)
    port = await proxy.start()
    behind = Db(url._replace(netloc=f"{url.username}:{url.password}@127.0.0.1:{port}").geturl())
    await behind.connect()
    try:
        assert await check(behind, cache) == []
        proxy.frozen = True
        # asyncio.wait, not wait_for: wait_for would itself hang on a check that ignores cancellation.
        task = asyncio.create_task(check(behind, cache))
        done, _ = await asyncio.wait({task}, timeout=5)
        assert done, "check() still running after 5 s"
        assert task.result() is None
    finally:
        proxy.close()
        behind.pool.terminate()
