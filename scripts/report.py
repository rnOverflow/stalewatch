"""Run each strategy against the same traffic and faults, and print a comparison table.

This resets Postgres and Redis, so the app must be stopped (`make report` does that).
"""

import asyncio
import os

from app.cache import Cache
from app.checker import check
from app.db import Db
from app.sim import CHECK_INTERVAL, Sim
from app.strategies import STRATEGIES

FAULTS = {"fill", "delay", "reorder", "drop"}
SEED = 1
SECONDS = 60
SETTLE = 3.2  # past the checker's 3 s grace period


def run(strategy: str, seconds: float) -> dict:
    return asyncio.run(_run(strategy, seconds))


async def _run(strategy: str, seconds: float) -> dict:
    db = Db(os.environ["DATABASE_URL"])
    cache = Cache(os.environ["REDIS_URL"])
    sim = Sim(db, cache, seed=SEED)
    sim.set_faults(FAULTS)
    try:
        await sim.start(strategy)
        loop = asyncio.get_running_loop()
        end = loop.time() + seconds
        stale, consistent = [], []
        while loop.time() < end:
            await asyncio.sleep(CHECK_INTERVAL)
            snap = sim.snapshot()
            if snap["error"]:
                raise RuntimeError(snap["error"])
            if snap["consistent_pct"] is not None:  # None until the first check
                stale.append(len(snap["stale"]))
                consistent.append(snap["consistent_pct"])
        await sim.stop_traffic_and_drain()
        await asyncio.sleep(SETTLE)
        left = await check(db, cache)
        if left is None:
            raise RuntimeError("Postgres or Redis unreachable")
        return {
            "strategy": strategy,
            "peak_stale": max(stale),
            "avg_consistent_pct": sum(consistent) / len(consistent),
            "stale_after_drain": len(left),
        }
    finally:
        await sim.stop()
        await cache.close()
        await db.close()


def main():
    rows = [run(strategy, SECONDS) for strategy in STRATEGIES]
    print("| Strategy | Peak stale keys | Average consistent | Stale after drain |")
    print("|---|---:|---:|---:|")
    for row in rows:
        print(
            f"| {row['strategy']} | {row['peak_stale']} | {row['avg_consistent_pct']:.1f}% "
            f"| {row['stale_after_drain']} |"
        )


if __name__ == "__main__":
    main()
