import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from app.cache import Cache
from app.db import Db
from app.sim import Sim

EVENT_INTERVAL = 0.5
PAGE = Path(__file__).parent / "static" / "index.html"

log = logging.getLogger(__name__)

# Neither constructor connects, so this works with the stores down.
sim = Sim(Db(os.environ["DATABASE_URL"]), Cache(os.environ["REDIS_URL"]))


class StrategyRequest(BaseModel):
    name: Literal["naive", "expiry", "versioned"]


class ChaosRequest(BaseModel):
    faults: list[Literal["fill", "delay", "reorder", "drop"]]


@asynccontextmanager
async def lifespan(app: FastAPI):
    try:
        await sim.start()
    except Exception as error:  # serve the page anyway; Reset tries again
        log.warning("not started: %r", error)
    yield
    await sim.stop()
    await sim.cache.close()
    await sim.db.close()


app = FastAPI(lifespan=lifespan)


async def restart(strategy: str) -> dict:
    try:
        await sim.start(strategy)
    except Exception as error:
        raise HTTPException(503, sim.snapshot()["error"]) from error
    return sim.snapshot()


@app.get("/")
async def page():
    return FileResponse(PAGE)


@app.get("/snapshot")
async def snapshot():
    return sim.snapshot()


@app.get("/events")
async def events():
    async def stream():
        while True:
            yield f"data: {json.dumps(sim.snapshot())}\n\n"
            await asyncio.sleep(EVENT_INTERVAL)

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


@app.post("/strategy")
async def strategy(request: StrategyRequest):
    return await restart(request.name)


@app.post("/chaos")
async def chaos(request: ChaosRequest):
    sim.set_faults(set(request.faults))
    return sim.snapshot()


@app.post("/reset")
async def reset():
    return await restart(sim.strategy)
