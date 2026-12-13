import asyncio
import os
from urllib.parse import urlsplit

import httpx
import pytest
from test_checker import FreezableProxy

from app import main
from app.cache import Cache
from app.db import Db
from app.sim import Sim

DEAD_DSN = "postgresql://stalewatch:stalewatch@localhost:1/stalewatch"


async def test_frozen_postgres_fails_every_db_method_in_time(db):
    url = urlsplit(db.dsn)
    proxy = FreezableProxy(url.hostname, url.port)
    port = await proxy.start()
    behind = Db(url._replace(netloc=f"{url.username}:{url.password}@127.0.0.1:{port}").geturl())
    await behind.connect()
    try:
        proxy.frozen = True
        calls = {
            "get": behind.get(1),
            "write": behind.write(1, "new", outbox=True),
            "all_items": behind.all_items(),
            "pending": behind.pending(),
            "ack": behind.ack(1),
            "reset": behind.reset(),
        }
        tasks = {name: asyncio.create_task(call) for name, call in calls.items()}
        # asyncio.wait, not wait_for: wait_for would itself hang on a call that ignores cancellation.
        done, _ = await asyncio.wait(tasks.values(), timeout=8)
        assert [name for name, task in tasks.items() if task not in done] == []
        assert [name for name, task in tasks.items() if task.exception() is None] == []
    finally:
        proxy.close()
        behind.pool.terminate()


async def test_unconnected_db_fails_cleanly():
    db = Db(DEAD_DSN)
    with pytest.raises(OSError):
        await db.connect()
    assert db.pool is None
    with pytest.raises(ConnectionError):
        await db.get(1)


async def test_server_starts_with_stores_down_and_recovers_on_reset(monkeypatch):
    sim = Sim(Db(DEAD_DSN), Cache("redis://localhost:1"))
    monkeypatch.setattr(main, "sim", sim)
    transport = httpx.ASGITransport(app=main.app)
    async with main.lifespan(main.app):
        async with httpx.AsyncClient(transport=transport, base_url="http://test", timeout=10) as client:
            assert (await client.get("/")).status_code == 200
            snap = (await client.get("/snapshot")).json()
            assert snap["consistent_pct"] is None and "Postgres" in snap["error"]

            response = await client.post("/strategy", json={"name": "versioned"})
            assert response.status_code == 503 and "Postgres" in response.json()["detail"]

            sim.db.dsn = os.environ["DATABASE_URL"]
            response = await client.post("/reset")
            assert response.status_code == 503 and "Redis" in response.json()["detail"]

            await sim.cache.close()
            sim.cache = Cache(os.environ["REDIS_URL"])
            response = await client.post("/reset")
            assert response.status_code == 200
            await asyncio.sleep(0.2)
            snap = sim.snapshot()
            assert snap["strategy"] == "versioned"
            assert snap["consistent_pct"] == 100 and snap["error"] is None
