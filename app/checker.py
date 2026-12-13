import asyncio

import asyncpg
from redis.exceptions import RedisError

from app.cache import Cache
from app.db import Db

KEYS = range(100)
# Also covers a hung store. Kept under the grace period: a write that lands after
# the cache read is then too young at the database read to be reported.
TIMEOUT = 2.0


async def check(db: Db, cache: Cache, grace: float = 3.0) -> list[int] | None:
    """Stale keys, or None if either store is unreachable."""
    try:
        async with asyncio.timeout(TIMEOUT):
            # Cache first, so a write between the two reads looks fresh, not stale.
            # One at a time: concurrent gets would use up the client's 100 connections.
            entries = {key: await cache.get(key) for key in KEYS}
            items = await db.all_items()
    except (RedisError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
        return None
    stale = []
    for key, entry in entries.items():
        if entry is None or entry.get("tomb"):
            continue
        version, age = items[key]
        if entry["v"] < version and age > grace:
            stale.append(key)
    return stale
