import asyncio
import random
from typing import Awaitable, Callable, Coroutine


class Chaos:
    """Delays, reorders and drops cache messages. No faults means chaos off."""

    def __init__(self, seed: int = 1, max_delay: float = 0.5, drop_p: float = 0.3):
        self.faults: set[str] = set()
        self.rng = random.Random(seed)
        self.max_delay = max_delay
        self.drop_p = drop_p
        # The one message held back by `reorder`: resolves True to send it, False to discard it.
        self._held: asyncio.Future | None = None
        self._tasks: set[asyncio.Task] = set()

    async def before_fill(self, key: int):
        if "fill" in self.faults:
            await self._sleep()

    async def deliver(self, send: Callable[[], Awaitable[None]]) -> bool:
        """Send one message through the faults. False means it was not sent."""
        if "drop" in self.faults and self.rng.random() < self.drop_p:
            return False
        if "delay" in self.faults:
            await self._sleep()
        if "reorder" in self.faults:
            if self._held is None:
                return await self._hold(send)
            held = self._held
            await send()
            if not held.done():
                held.set_result(True)
            return True
        await send()
        return True

    def spawn(self, coro: Coroutine) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def drain(self):
        while self._tasks:
            await asyncio.wait(self._tasks)

    async def cancel(self):
        # A held message may belong to a caller that awaits deliver(), not to a spawned task.
        if self._held is not None:
            if not self._held.done():
                self._held.set_result(False)
            self._held = None
        for task in self._tasks:
            task.cancel()
        await self.drain()

    async def _sleep(self):
        await asyncio.sleep(self.rng.uniform(0, self.max_delay))

    async def _hold(self, send: Callable[[], Awaitable[None]]) -> bool:
        held = self._held = asyncio.get_running_loop().create_future()
        try:
            # Unlike wait_for, wait leaves the future alone when it times out.
            await asyncio.wait([held], timeout=self.max_delay)
        finally:
            if self._held is held:
                self._held = None
        if held.done() and not held.result():
            return False
        await send()
        return True
