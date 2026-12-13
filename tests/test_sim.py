import asyncio
import gc

import pytest

from app.checker import check
from app.sim import MAX_READS, MAX_WRITES, Sim

ALL_FAULTS = {"fill", "delay", "reorder", "drop"}


@pytest.fixture
async def sim(db, cache):
    s = Sim(db, cache)
    s.set_faults(ALL_FAULTS)
    yield s
    await s.stop()


def traffic_loops():
    return [t for t in asyncio.all_tasks() if t.get_coro().__qualname__ == "Sim._generate"]


async def test_naive_goes_red(sim):
    await sim.start("naive")
    await asyncio.sleep(10)
    assert sim.snapshot()["stale"]


async def test_versioned_ends_clean(sim, db, cache):
    await sim.start("versioned")
    await asyncio.sleep(10)
    await sim.stop_traffic_and_drain()
    await asyncio.sleep(3.2)
    assert await check(db, cache) == []


async def test_restart_discards_in_flight_work(sim, db, cache):
    await sim.start()
    await asyncio.sleep(2)
    sim._traffic.cancel()  # the generator only: its reads and writes stay in flight
    await sim.start("versioned")
    await asyncio.sleep(2)
    # Cache first, so a write between the two reads cannot look like a higher version.
    entries = {key: await cache.get(key) for key in range(100)}
    items = await db.all_items()
    assert [k for k, e in entries.items() if e and e["v"] > items[k][0]] == []


async def test_pending_fill_does_not_land_in_the_new_run(sim, db, cache):
    release = asyncio.Event()

    async def hold(key):
        await release.wait()

    await sim.start()
    sim.chaos.before_fill = hold  # this run's chaos only: every fill stays pending
    for key in range(100):
        await db.write(key, "newer", outbox=False)
    await asyncio.sleep(0.5)  # fills of version 2 are now pending
    await sim.start("versioned")
    release.set()
    await asyncio.sleep(0.5)
    entries = {key: await cache.get(key) for key in range(100)}
    items = await db.all_items()
    assert [k for k, e in entries.items() if e and e["v"] > items[k][0]] == []


async def test_concurrent_starts_leave_one_loop(sim):
    await asyncio.gather(sim.start(), sim.start("expiry"), sim.start("versioned"))
    assert traffic_loops() == [sim._traffic]


async def test_snapshot(sim):
    await sim.start("versioned")
    await asyncio.sleep(0.2)
    snap = sim.snapshot()
    assert set(snap) == {"strategy", "faults", "stale", "consistent_pct", "reads", "error"}
    assert snap["strategy"] == "versioned" and snap["faults"] == sorted(ALL_FAULTS)
    assert snap["consistent_pct"] == 100 and snap["error"] is None


async def test_unknown_strategy_leaves_the_run_alone(sim):
    await sim.start()
    loop = sim._traffic
    with pytest.raises(ValueError):
        await sim.start("bogus")
    assert not loop.done() and sim.snapshot()["strategy"] == "naive"


async def test_rates_are_met(sim, db):
    writes = []
    real = db.write

    async def record(key, value, outbox):
        writes.append(key)
        return await real(key, value, outbox)

    db.write = record
    await sim.start()
    await asyncio.sleep(4)
    assert 1800 < sim.snapshot()["reads"] < 2200
    # 4 s at 5 writes/s, and one in five of them writes twice.
    assert 21 <= len(writes) <= 25


async def test_every_start_repeats_the_traffic(sim, db):
    writes = []
    real = db.write

    async def record(key, value, outbox):
        writes.append((key, value))
        return await real(key, value, outbox)

    db.write = record
    runs = []
    for name in ("naive", "versioned"):
        writes.clear()
        await sim.start(name)
        await asyncio.sleep(1.5)
        await sim.stop()
        runs.append(writes[:6])
    assert len(runs[0]) == 6 and runs[0] == runs[1]


async def test_hung_database_does_not_pile_up_tasks(sim, db):
    async def hang(*args, **kwargs):
        await asyncio.Event().wait()

    db.get = db.write = hang
    before = len(asyncio.all_tasks())
    await sim.start()
    await asyncio.sleep(2)
    # generator, relay, checker and the capped traffic
    assert len(asyncio.all_tasks()) - before <= MAX_READS + MAX_WRITES + 10
    await asyncio.wait_for(sim.stop(), 2)
    assert len(asyncio.all_tasks()) == before


async def test_store_errors_do_not_stop_traffic_or_go_unretrieved(sim, cache, caplog):
    async def fail(*args, **kwargs):
        raise ConnectionError("redis down")

    cache.get = cache.delete = fail
    sim.set_faults(set())
    await sim.start()
    await asyncio.sleep(1)
    assert not sim._traffic.done()
    assert sim.snapshot()["consistent_pct"] is None and sim.snapshot()["error"]
    await sim.stop()
    gc.collect()
    assert "never retrieved" not in caplog.text
    assert caplog.text.count("traffic failing") == 1


async def test_start_works_after_a_failed_start(sim, db):
    real = db.reset

    async def fail():
        raise ConnectionError("postgres down")

    await sim.start()
    db.reset = fail
    with pytest.raises(ConnectionError):
        await sim.start("versioned")
    snap = sim.snapshot()
    assert snap["consistent_pct"] is None and snap["error"] and not traffic_loops()
    db.reset = real
    await sim.start("versioned")
    await asyncio.sleep(0.2)
    assert traffic_loops() == [sim._traffic] and sim.snapshot()["error"] is None


async def test_checker_bug_shows_no_figure_and_keeps_checking(sim, monkeypatch):
    async def broken(*args):
        raise KeyError(3)

    await sim.start("versioned")
    await asyncio.sleep(0.2)
    monkeypatch.setattr("app.sim.check", broken)
    await asyncio.sleep(0.7)
    snap = sim.snapshot()
    assert snap["consistent_pct"] is None and snap["stale"] == [] and "KeyError" in snap["error"]
    monkeypatch.undo()
    await asyncio.sleep(0.7)
    assert sim.snapshot()["error"] is None
