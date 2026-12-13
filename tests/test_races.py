import asyncio

from app.chaos import Chaos
from app.outbox import Relay
from app.strategies import make


class Gate(Chaos):
    """Holds a cache fill between its database read and its cache write."""

    def __init__(self):
        super().__init__()
        self.reading = asyncio.Event()
        self.release = asyncio.Event()

    async def before_fill(self, key):
        self.reading.set()
        await self.release.wait()


async def late_fill(name, db, cache):
    gate = Gate()
    s = make(name, db, cache, gate)
    reader = asyncio.create_task(s.read(1))
    await gate.reading.wait()
    await s.write(1, "new")
    if s.uses_outbox:
        await Relay(db, cache, gate).tick()
    await gate.drain()
    gate.release.set()
    await reader
    return await cache.get(1)


async def test_naive_goes_stale(db, cache):
    assert (await late_fill("naive", db, cache))["v"] == 1


async def test_versioned_rejects_late_fill(db, cache):
    assert (await late_fill("versioned", db, cache)) == {"v": 2, "tomb": True}


async def test_dropped_invalidation_is_retried(db, cache):
    chaos = Chaos(drop_p=1)
    chaos.faults = {"drop"}
    s = make("versioned", db, cache, chaos)
    relay = Relay(db, cache, chaos)
    await s.read(1)
    await s.write(1, "new")
    await relay.tick()
    assert await db.pending()
    chaos.faults = set()
    await relay.tick()
    assert not await db.pending() and (await s.read(1)) == (2, "new")


async def test_naive_dropped_delete_stays_stale(db, cache):
    chaos = Chaos(drop_p=1)
    chaos.faults = {"drop"}
    s = make("naive", db, cache, chaos)
    await s.read(1)
    await s.write(1, "new")
    await chaos.drain()
    assert (await s.read(1))[0] == 1


async def test_expiry_sets_ttl(db, cache):
    await make("expiry", db, cache, Chaos()).read(1)
    assert 0 < await cache.redis.pttl(1) <= 10000
