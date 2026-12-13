import asyncio

import pytest

from app.chaos import Chaos
from app.outbox import Relay
from app.strategies import make


def intercept(cache, before):
    """Run `before(key)` ahead of every tombstone send."""
    real = cache.set_if_newer

    async def set_if_newer(key, entry, ttl=None):
        await before(key)
        return await real(key, entry, ttl)

    cache.set_if_newer = set_if_newer


async def until(condition):
    async with asyncio.timeout(2):
        while not await condition():
            await asyncio.sleep(0.01)


async def stop(task):
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_unknown_strategy_is_rejected(db, cache):
    with pytest.raises(ValueError):
        make("bogus", db, cache, Chaos())


async def test_tombstone_has_60s_ttl(db, cache):
    await db.write(1, "new", outbox=True)
    await Relay(db, cache, Chaos()).tick()
    assert 59000 < await cache.redis.pttl(1) <= 60000


async def test_pending_rows_are_delivered_concurrently_so_reorder_swaps_them(db, cache):
    sent = []

    async def record(key):
        sent.append(key)

    intercept(cache, record)
    chaos = Chaos()
    chaos.faults = {"reorder"}
    await db.write(1, "new", outbox=True)
    await db.write(2, "new", outbox=True)
    await Relay(db, cache, chaos).tick()
    assert sent == [2, 1]
    assert await db.pending() == []


async def test_failed_send_does_not_lose_the_others(db, cache):
    async def fail_key_1(key):
        if key == 1:
            raise ConnectionError("redis down")

    intercept(cache, fail_key_1)
    await db.write(1, "new", outbox=True)
    await db.write(2, "new", outbox=True)
    await Relay(db, cache, Chaos()).tick()
    assert [row[1] for row in await db.pending()] == [1]
    assert await cache.get(2) == {"v": 2, "tomb": True}


async def test_row_in_flight_is_not_sent_twice(db, cache):
    sends, release = [], asyncio.Event()

    async def hang(key):
        sends.append(key)
        await release.wait()

    intercept(cache, hang)
    await db.write(1, "new", outbox=True)
    relay = Relay(db, cache, Chaos())
    first = asyncio.create_task(relay.tick())
    await until(lambda: asyncio.sleep(0, sends))
    await asyncio.wait_for(relay.tick(), 1)
    assert sends == [1]
    release.set()
    await first


async def test_run_delivers_new_rows_while_an_earlier_one_is_slow(db, cache):
    started = asyncio.Event()

    async def hang_key_1(key):
        if key == 1:
            started.set()
            await asyncio.Event().wait()

    intercept(cache, hang_key_1)
    await db.write(1, "new", outbox=True)
    task = asyncio.create_task(Relay(db, cache, Chaos(), interval=0.01).run())
    await started.wait()
    await db.write(2, "new", outbox=True)
    await until(lambda: cache.get(2))
    await stop(task)


async def test_cancelling_run_cancels_in_flight_deliveries(db, cache):
    started, cancelled = asyncio.Event(), []

    async def hang(key):
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(key)
            raise

    intercept(cache, hang)
    await db.write(1, "new", outbox=True)
    before = asyncio.all_tasks()
    task = asyncio.create_task(Relay(db, cache, Chaos(), interval=0.01).run())
    await started.wait()
    await stop(task)
    assert cancelled == [1]
    assert asyncio.all_tasks() == before
    assert await db.pending()


async def test_run_survives_a_store_outage(db, cache):
    real, calls = db.pending, []

    async def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("postgres down")
        return await real()

    db.pending = flaky
    await db.write(1, "new", outbox=True)
    task = asyncio.create_task(Relay(db, cache, Chaos(), interval=0.01).run())
    await until(lambda: cache.get(1))
    assert not task.done()
    await stop(task)


async def test_delivery_cancelled_before_it_starts_is_retried(db, cache):
    real = db.pending

    async def cancel_after_read():
        rows = await real()
        # Runs before the delivery tasks created from these rows take their first step.
        asyncio.get_running_loop().call_soon(tick.cancel)
        return rows

    db.pending = cancel_after_read
    await db.write(1, "new", outbox=True)
    relay = Relay(db, cache, Chaos())
    tick = asyncio.create_task(relay.tick())
    with pytest.raises(asyncio.CancelledError):
        await tick
    db.pending = real
    await relay.tick()
    assert await db.pending() == []
