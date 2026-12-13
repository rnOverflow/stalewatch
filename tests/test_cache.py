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
