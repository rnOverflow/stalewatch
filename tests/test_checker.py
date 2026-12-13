from app.cache import Cache
from app.checker import check


async def test_old_version_after_grace_is_stale(db, cache):
    await cache.set(1, {"v": 1, "value": "item-1"})
    await db.write(1, "new", outbox=False)
    assert await check(db, cache, grace=0) == [1]


async def test_fresh_write_not_reported(db, cache):
    await cache.set(1, {"v": 1, "value": "item-1"})
    await db.write(1, "new", outbox=False)
    assert await check(db, cache) == []


async def test_missing_and_tombstone_consistent(db, cache):
    await db.write(1, "new", outbox=False)
    assert await check(db, cache, grace=0) == []
    await cache.set(1, {"v": 1, "tomb": True})
    assert await check(db, cache, grace=0) == []


async def test_unreachable_redis_returns_none(db):
    dead = Cache("redis://localhost:1")
    assert await check(db, dead) is None
    await dead.close()
