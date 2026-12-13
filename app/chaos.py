import asyncio
import logging
import random
from typing import Awaitable, Callable, Coroutine

log = logging.getLogger(__name__)


class Chaos:
    """Delays, reorders and drops cache messages. No faults means chaos off."""

    def __init__(self, seed: int = 1, max_delay: float = 0.5, drop_p: float = 0.3):
        self.faults: set[str] = set()
        # One generator per draw type: the number of fills differs between strategies and
        # must not change which messages get dropped or delayed.
        self._fill_rng = random.Random(f"{seed}:fill")
        self._drop_rng = random.Random(f"{seed}:drop")
        self._delay_rng = random.Random(f"{seed}:delay")
        self.max_delay = max_delay
        self.drop_p = drop_p
        # Wakes the one message held back by `reorder`.
        self._held: asyncio.Future | None = None
        self._releasing: set[asyncio.Future] = set()  # held messages being sent right now
        self._cancels = 0  # a message held before a cancel() is discarded
        self._tasks: set[asyncio.Task] = set()

    async def before_fill(self, key: int):
        if "fill" in self.faults:
            await self._sleep(self._fill_rng)

    async def deliver(self, send: Callable[[], Awaitable[None]]) -> bool:
        """Send one message through the faults. False means it was not sent."""
        if "drop" in self.faults and self._drop_rng.random() < self.drop_p:
            return False
        if "delay" in self.faults:
            await self._sleep(self._delay_rng)
        if "reorder" in self.faults:
            if self._held is None:
                return await self._hold(send)
            held = self._held
            await send()
            if not held.done():
                held.set_result(None)
            return True
        await send()
        return True

    def spawn(self, coro: Coroutine) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._done)
        return task

    def _done(self, task: asyncio.Task):
        self._tasks.discard(task)
        # Retrieve a failed send, or asyncio reports each one as never retrieved.
        if not task.cancelled() and task.exception():
            log.debug("message not sent: %r", task.exception())

    async def drain(self):
        while self._tasks:
            await asyncio.wait(self._tasks)

    async def cancel(self):
        # A held message may belong to a caller that awaits deliver(), not to a spawned task.
        self._cancels += 1
        if self._held is not None:
            if not self._held.done():
                self._held.set_result(None)
            self._held = None
        for task in self._tasks:
            task.cancel()
        await self.drain()
        if self._releasing:
            await asyncio.wait(self._releasing)

    async def _sleep(self, rng: random.Random):
        await asyncio.sleep(rng.uniform(0, self.max_delay))

    async def _hold(self, send: Callable[[], Awaitable[None]]) -> bool:
        loop = asyncio.get_running_loop()
        held = self._held = loop.create_future()
        cancels = self._cancels
        try:
            # Unlike wait_for, wait leaves the future alone when it times out.
            await asyncio.wait([held], timeout=self.max_delay)
        finally:
            if self._held is held:
                self._held = None
        if cancels != self._cancels:
            return False
        sending = loop.create_future()
        self._releasing.add(sending)
        try:
            await send()
        finally:
            self._releasing.discard(sending)
            sending.set_result(None)
        return True
