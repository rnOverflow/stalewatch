import httpx
import pytest

from app import main


@pytest.fixture
async def client():
    main.sim.set_faults(set())
    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def test_snapshot_shape(client):
    snap = (await client.get("/snapshot")).json()
    assert set(snap) == {"strategy", "faults", "stale", "consistent_pct", "reads", "error"}


async def test_unknown_strategy_is_422(client):
    before = main.sim.snapshot()
    response = await client.post("/strategy", json={"name": "bogus"})
    assert response.status_code == 422
    assert main.sim.snapshot() == before


async def test_unknown_fault_is_422(client):
    before = main.sim.snapshot()
    response = await client.post("/chaos", json={"faults": ["drop", "bogus"]})
    assert response.status_code == 422
    assert main.sim.snapshot() == before


async def test_chaos_sets_faults(client):
    response = await client.post("/chaos", json={"faults": ["fill", "drop"]})
    assert response.status_code == 200
    assert main.sim.snapshot()["faults"] == ["drop", "fill"]


async def test_page_served(client):
    response = await client.get("/")
    assert response.status_code == 200 and "Unleash chaos" in response.text
