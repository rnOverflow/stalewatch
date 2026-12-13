import asyncio
import logging
from typing import Callable

from app.cache import Cache
from app.chaos import Chaos
from app.db import Db

TOMBSTONE_TTL = 60

log = logging.getLogger(__name__)


class Relay:
    """Sends a tombstone for each outbox row, and retries until one gets through."""

    def __init__(self, db: Db, cache: Cache, chaos: Chaos, interval: float = 0.1):
        self.db = db
        self.cache = cache
        self.chaos = chaos
        self.interval = interval
        self._in_flight: set[int] = set()
        # Keeps a read of the outbox from overlapping an ack, which would send the acked row again.
        self._lock = asyncio.Lock()

    async def run(self):
        # The task group cancels and awaits the deliveries when run() is cancelled.
        async with asyncio.TaskGroup() as group:
            while True:
                try:
                    await self._start(group.create_task)
                except Exception as error:
                    log.warning("outbox not read: %r", error)
                await asyncio.sleep(self.interval)

    async def tick(self):
        await asyncio.gather(*await self._start(asyncio.create_task))

    async def _start(self, create_task: Callable) -> list[asyncio.Task]:
        """Start one delivery per pending row that is not already in flight."""
        async with self._lock:
            rows = [row for row in await self.db.pending() if row[0] not in self._in_flight]
            return [self._claim(create_task, *row) for row in rows]

    def _claim(self, create_task: Callable, id: int, key: int, version: int) -> asyncio.Task:
        self._in_flight.add(id)
        task = create_task(self._send(id, key, version))
        # A callback, not `finally`: a task cancelled before its first step never runs its body.
        task.add_done_callback(lambda _: self._in_flight.discard(id))
        return task

    async def _send(self, id: int, key: int, version: int):
        entry = {"v": version, "tomb": True}
        try:
            if await self.chaos.deliver(lambda: self.cache.set_if_newer(key, entry, TOMBSTONE_TTL)):
                async with self._lock:
                    await self.db.ack(id)
        except Exception as error:
            log.warning("outbox row %s not delivered: %r", id, error)
