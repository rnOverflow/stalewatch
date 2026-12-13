import asyncio

import asyncpg
import pytest

from app.sim import MAX_READS, MAX_WRITES


async def test_pool_covers_everything_in_flight(cache):
    # Capped reads and writes, plus as much again for what the caps do not count:
    # burst reads, chaos sends, relay deliveries and the checker.
    await asyncio.gather(*(cache.get(0) for _ in range(2 * (MAX_READS + MAX_WRITES))))


async def test_older_version_rejected(cache):
    assert await cache.set_if_newer(1, {"v": 2, "value": "new"})
    assert not await cache.set_if_newer(1, {"v": 1, "value": "old"})
    assert (await cache.get(1))["value"] == "new"

async def test_tombstone_blocks_late_fill(cache):
    await cache.set_if_newer(1, {"v": 2, "tomb": True}, ttl=60)
    assert not await cache.set_if_newer(1, {"v": 1, "value": "old"})

async def test_same_version_fill_replaces_tombstone(cache):
    await cache.set_if_newer(1, {"v": 2, "tomb": True}, ttl=60)
    assert await cache.set_if_newer(1, {"v": 2, "value": "new"})

async def test_tombstone_does_not_replace_same_version_value(cache):
    await cache.set_if_newer(1, {"v": 2, "value": "new"})
    assert not await cache.set_if_newer(1, {"v": 2, "tomb": True}, ttl=60)

async def test_write_bumps_version_and_fills_outbox(db):
    assert await db.write(1, "x", outbox=True) == 2
    assert [(k, v) for _, k, v in await db.pending()] == [(1, 2)]


async def test_failed_outbox_insert_leaves_the_item_unchanged(db):
    async with db.pool.acquire() as con:
        await con.execute("ALTER TABLE outbox ADD CHECK (false)")  # the next reset drops it
    with pytest.raises(asyncpg.CheckViolationError):
        await db.write(1, "new", outbox=True)
    assert await db.get(1) == (1, "item-1")
