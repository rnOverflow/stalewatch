import asyncio
import logging
import random

from app.cache import Cache
from app.chaos import Chaos
from app.checker import KEYS, check
from app.db import Db
from app.outbox import Relay
from app.strategies import STRATEGIES, Strategy, make

READS_PER_S = 500
WRITES_PER_S = 5
BURST_EVERY = 5  # one write in five is a burst
BURST_GAP = 0.05
TICK = 0.01
# Operations in flight. Past these a hung store makes traffic skip instead of piling up.
MAX_READS = 200
MAX_WRITES = 50
MAX_READS_PER_TICK = 50  # catch up gradually after a stall
CHECK_INTERVAL = 0.5

log = logging.getLogger(__name__)


async def _cancel(*tasks: asyncio.Task | None):
    running = [task for task in tasks if task is not None]
    for task in running:
        task.cancel()
    if running:
        await asyncio.wait(running)


class Sim:
    """One run at a time: traffic, chaos, outbox relay and checker."""

    def __init__(self, db: Db, cache: Cache, seed: int = 1):
        self.db = db
        self.cache = cache
        self.seed = seed
        self.strategy = "naive"
        self.chaos = Chaos(seed)
        self._lock = asyncio.Lock()
        self._traffic: asyncio.Task | None = None
        self._relay: asyncio.Task | None = None
        self._checker: asyncio.Task | None = None
        self._reads: set[asyncio.Task] = set()
        self._writes: set[asyncio.Task] = set()
        self._clear()

    async def start(self, strategy: str = "naive"):
        if strategy not in STRATEGIES:
            raise ValueError(f"unknown strategy: {strategy}")
        async with self._lock:
            await self._stop()
            self.strategy = strategy
            self._clear()
            # A new Chaos restarts its random generators; the faults carry over.
            chaos = Chaos(self.seed)
            chaos.faults = self.chaos.faults
            self.chaos = chaos
            store = "Postgres"
            try:
                await self.db.reset()
                store = "Redis"
                await self.cache.flush()
            except Exception as error:
                self._error = f"reset failed, {store}: {str(error) or type(error).__name__}"
                raise
            run = make(strategy, self.db, self.cache, chaos)
            self._traffic = asyncio.create_task(self._generate(run))
            self._relay = asyncio.create_task(Relay(self.db, self.cache, chaos).run())
            self._checker = asyncio.create_task(self._watch())

    async def stop(self):
        async with self._lock:
            await self._stop()

    def set_faults(self, faults: set[str]):
        self.chaos.faults = set(faults)

    async def stop_traffic_and_drain(self):
        async with self._lock:
            await _cancel(self._traffic)
            while self._reads or self._writes:
                await asyncio.wait(self._reads | self._writes)
            await self.chaos.drain()
            while await self.db.pending():
                await asyncio.sleep(TICK)

    def snapshot(self) -> dict:
        return {
            "strategy": self.strategy,
            "faults": sorted(self.chaos.faults),
            "stale": list(self._stale or []),
            "consistent_pct": None if self._stale is None else 100 - len(self._stale),
            "reads": self._read_count,
            "error": self._error,
        }

    def _clear(self):
        self._stale: list[int] | None = None  # no figure until the first check
        self._error: str | None = None
        self._read_count = 0
        self._failed = False

    async def _stop(self):
        # The order matters: nothing may still be producing messages when chaos is cancelled,
        # and nothing may still be running when the stores are reset.
        await _cancel(self._traffic)
        await _cancel(*self._reads, *self._writes)
        await _cancel(self._relay)
        await self.chaos.cancel()
        await _cancel(self._checker)

    async def _generate(self, strategy: Strategy):
        read_keys = random.Random(f"{self.seed}:read")
        write_keys = random.Random(f"{self.seed}:write")
        loop = asyncio.get_running_loop()
        began = loop.time()
        reads = writes = 0
        while True:
            # Issue whatever is due by the clock, so a late wake-up does not lower the rate.
            # Keys are drawn even for skipped operations, to keep the sequence the same.
            elapsed = loop.time() - began
            for _ in range(min(int(elapsed * READS_PER_S) - reads, MAX_READS_PER_TICK)):
                reads += 1
                key = read_keys.choice(KEYS)
                if len(self._reads) < MAX_READS:
                    self._spawn(self._reads, self._read(strategy, key))
            for _ in range(int(elapsed * WRITES_PER_S) - writes):
                writes += 1
                key = write_keys.choice(KEYS)
                if len(self._writes) < MAX_WRITES:
                    self._spawn(self._writes, self._write(strategy, key, writes))
            await asyncio.sleep(TICK)

    def _spawn(self, group: set[asyncio.Task], coro):
        task = asyncio.create_task(self._guard(coro))
        group.add(task)
        task.add_done_callback(group.discard)

    async def _guard(self, coro):
        try:
            await coro
        except Exception as error:
            if not self._failed:  # once per run, not hundreds of times a second
                self._failed = True
                log.warning("traffic failing: %r", error)

    async def _read(self, strategy: Strategy, key: int):
        await strategy.read(key)
        self._read_count += 1

    async def _write(self, strategy: Strategy, key: int, number: int):
        await strategy.write(key, f"item-{key}-{number}")
        if number % BURST_EVERY == 0:
            # A read that fills while a second write lands: the late fill.
            self._spawn(self._reads, self._read(strategy, key))
            await asyncio.sleep(BURST_GAP)
            await strategy.write(key, f"item-{key}-{number}b")

    async def _watch(self):
        while True:
            try:
                self._stale = await check(self.db, self.cache)
                self._error = "Postgres or Redis unreachable" if self._stale is None else None
            except Exception as error:
                # A dead checker would leave the last figure, possibly all green, on screen.
                message = f"checker failed: {error!r}"
                if message != self._error:
                    log.exception("checker failed")
                self._stale, self._error = None, message
            await asyncio.sleep(CHECK_INTERVAL)
