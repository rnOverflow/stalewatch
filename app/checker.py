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
    loop = asyncio.get_running_loop()
    try:
        async with asyncio.timeout(TIMEOUT):
            # Cache first, so a write between the two reads looks fresh, not stale.
            # One at a time: concurrent gets would take 100 of the pool's connections from traffic.
            start = loop.time()
            entries = {key: await cache.get(key) for key in KEYS}
            items = await db.all_items()
            elapsed = loop.time() - start
    except (RedisError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
        return None
    stale = []
    for key, entry in entries.items():
        if entry is None or entry.get("tomb"):
            continue
        version, age = items[key]
        # `age` is taken after the cache reads, so discount the time they took.
        if entry["v"] < version and age - elapsed > grace:
            stale.append(key)
    return stale
