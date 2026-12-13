from app.cache import Cache
from app.chaos import Chaos
from app.db import Db


class Strategy:
    """Naive: read through the cache, delete the key after a write."""

    uses_outbox = False
    ttl: float | None = None

    def __init__(self, db: Db, cache: Cache, chaos: Chaos):
        self.db = db
        self.cache = cache
        self.chaos = chaos

    async def read(self, key: int) -> tuple[int, str]:
        entry = await self.cache.get(key)
        if entry is not None and not entry.get("tomb"):
            return entry["v"], entry["value"]
        version, value = await self.db.get(key)
        await self.chaos.before_fill(key)
        await self._fill(key, {"v": version, "value": value})
        return version, value

    async def write(self, key: int, value: str) -> int:
        version = await self.db.write(key, value, outbox=self.uses_outbox)
        self.chaos.spawn(self.chaos.deliver(lambda: self.cache.delete(key)))
        return version

    async def _fill(self, key: int, entry: dict):
        await self.cache.set(key, entry, self.ttl)


class Expiry(Strategy):
    ttl = 10


class Versioned(Strategy):
    uses_outbox = True

    async def write(self, key: int, value: str) -> int:
        # The outbox row commits with the write; the relay sends the tombstone.
        return await self.db.write(key, value, outbox=True)

    async def _fill(self, key: int, entry: dict):
        await self.cache.set_if_newer(key, entry)


STRATEGIES = {"naive": Strategy, "expiry": Expiry, "versioned": Versioned}


def make(name: str, db: Db, cache: Cache, chaos: Chaos) -> Strategy:
    if name not in STRATEGIES:
        raise ValueError(f"unknown strategy: {name}")
    return STRATEGIES[name](db, cache, chaos)
