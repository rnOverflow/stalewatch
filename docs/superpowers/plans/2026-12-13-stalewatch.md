# Stalewatch Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A live dashboard where chaos makes a cache go stale, and a versioned strategy keeps it correct.

**Architecture:** One FastAPI/asyncio service holds the traffic generator, chaos layer, outbox relay and checker. Postgres is the source of truth and Redis is the cache. The browser gets snapshots by server-sent events.

**Tech Stack:** Python 3.12, FastAPI, uvicorn, asyncpg, redis (asyncio), pytest + pytest-asyncio + httpx, Postgres 16, Redis 7, Docker Compose, plain HTML/JS.

**Spec:** `docs/superpowers/specs/2026-12-13-stalewatch-design.md`

## Global Constraints
- Everything runs in Docker; tests run with `docker compose run --rm app pytest` (the host has Python 3.9).
- 100 items, keys 0-99.
- Stale: cache holds an older version than the database AND that write is more than 3.0 s old.
- Missing entry and tombstone count as consistent. Tombstone TTL 60 s. Expiry strategy TTL 10 s.
- Every injected delay is at most 0.5 s.
- Fault names: `fill`, `delay`, `reorder`, `drop`. Strategy names: `naive`, `expiry`, `versioned`.
- Unreachable Postgres or Redis gives no consistency figure, never 100%.
- Strategies face identical traffic and faults, from seeded random generators.
- One plain HTML page, no front-end build.

## Review Focus
- Reset or strategy switch while fills and invalidations are in flight: old work must not land in the new run (Task 5).
- Redis or Postgres down: dashboard shows the error and no figure (Tasks 4, 6).
- Rapid repeated switching: never two traffic loops at once (Task 5).
- Unknown strategy or fault name in a request: 422, state unchanged (Task 6).
- A fill of version N arriving after the tombstone of version N: it must be cached (Task 1).

---

### Task 1: Scaffold, database and versioned cache write

**Files:** Create `.gitignore`, `requirements.txt`, `Dockerfile`, `docker-compose.yml`, `Makefile`, `pytest.ini`, `app/__init__.py`, `app/db.py`, `app/cache.py`, `tests/conftest.py`, `tests/test_cache.py`

**Interfaces (Produces):**
- `db.Db(dsn)`: `async connect()`, `async reset()` (drop and recreate tables, seed 100 items at version 1), `async get(key) -> tuple[int, str]` (version, value), `async write(key, value, outbox: bool) -> int` (new version; with `outbox`, the outbox row is inserted in the same transaction), `async all_items() -> dict[int, tuple[int, float]]` (version, age in seconds), `async pending() -> list[tuple[int, int, int]]` (id, key, version), `async ack(id)`, `async close()`
- Tables: `items(key int primary key, value text, version int, updated_at timestamptz)`, `outbox(id bigserial primary key, key int, version int)`; writes set `updated_at = clock_timestamp()`
- `cache.Cache(url)`: `async get(key) -> dict | None` (`{"v": int, "value": str}` or `{"v": int, "tomb": true}`), `async set(key, entry, ttl: float | None = None)`, `async set_if_newer(key, entry, ttl=None) -> bool`, `async delete(key)`, `async flush()`, `async close()`
- Fixtures `db`, `cache`: connected and reset for each test
- Compose services `app`, `postgres`, `redis`, with healthchecks; `app` waits for healthy

- [ ] **Step 1:** `git init`, add the scaffold, then write `tests/test_cache.py`:

```python
async def test_older_version_rejected(cache):
    assert await cache.set_if_newer(1, {"v": 2, "value": "new"})
    assert not await cache.set_if_newer(1, {"v": 1, "value": "old"})
    assert (await cache.get(1))["value"] == "new"

async def test_tombstone_blocks_late_fill(cache):
    await cache.set_if_newer(1, {"v": 2, "tomb": True}, ttl=60)
    assert not await cache.set_if_newer(1, {"v": 1, "value": "old"})

async def test_same_version_fill_replaces_tombstone(cache):
    await cache.set_if_newer(1, {"v": 2, "tomb": True}, ttl=60)
    assert await cache.set_if_newer(1, {"v": 2, "value": "new"})

async def test_tombstone_does_not_replace_same_version_value(cache):
    await cache.set_if_newer(1, {"v": 2, "value": "new"})
    assert not await cache.set_if_newer(1, {"v": 2, "tomb": True}, ttl=60)

async def test_write_bumps_version_and_fills_outbox(db):
    assert await db.write(1, "x", outbox=True) == 2
    assert [(k, v) for _, k, v in await db.pending()] == [(1, 2)]
```

- [ ] **Step 2:** Run `docker compose run --rm app pytest tests/test_cache.py -v`. Expected: FAIL (no `app.cache`).
- [ ] **Step 3:** Implement `db.py` and `cache.py`. `set_if_newer` must be one Lua script, so the compare and the set are atomic:

```lua
local cur = redis.call('GET', KEYS[1])
if cur then
  local c, n = cjson.decode(cur), cjson.decode(ARGV[1])
  if not (n.v > c.v or (n.v == c.v and c.tomb and not n.tomb)) then return 0 end
end
if ARGV[2] ~= '' then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
else redis.call('SET', KEYS[1], ARGV[1]) end
return 1
```

- [ ] **Step 4:** Run the same command. Expected: 5 passed.
- [ ] **Step 5:** `git add -A && git commit -m "scaffold, database and versioned cache"`

### Task 2: Chaos layer

**Files:** Create `app/chaos.py`, `tests/test_chaos.py`

**Interfaces (Produces):** `chaos.Chaos(seed: int = 1, max_delay: float = 0.5, drop_p: float = 0.3)` with attribute `faults: set[str]` (empty = chaos off):
- `async before_fill(key: int)`: with `fill`, sleep uniform(0, max_delay)
- `async deliver(send: Callable[[], Awaitable[None]]) -> bool`: `drop` returns False without sending, with probability `drop_p`; `delay` sleeps first; `reorder` holds a message if none is already held; the next one is sent first and then releases it, or it is released after `max_delay`
- `spawn(coro) -> asyncio.Task`, `async drain()`, `async cancel()`: tracking for fire-and-forget work

- [ ] **Step 1:** Tests: `test_no_faults_sends_immediately` (`deliver` returns True, send called once); `test_drop_never_sends` (`drop_p=1`, returns False, not called); `test_reorder_swaps_two_messages` (spawn A then B, `drain()`, order is `["b", "a"]`); `test_lone_message_is_released` (one reordered message is sent within `max_delay`); `test_cancel_stops_pending_work` (cancel a delayed send, it never runs).
- [ ] **Step 2:** Run `pytest tests/test_chaos.py -v` in the container. Expected: FAIL.
- [ ] **Step 3:** Implement. Use its own `random.Random(seed)`.
- [ ] **Step 4:** Run again. Expected: 5 passed.
- [ ] **Step 5:** `git commit -am "chaos layer"` (add new files first)

### Task 3: Strategies and outbox relay

**Files:** Create `app/strategies.py`, `app/outbox.py`, `tests/test_races.py`

**Interfaces:**
- Consumes: `Db`, `Cache`, `Chaos`
- Produces: `strategies.make(name: str, db, cache, chaos) -> Strategy`, raising `ValueError` for an unknown name; `Strategy.read(key) -> tuple[int, str]`; `Strategy.write(key, value) -> int`; `Strategy.uses_outbox: bool`
- `outbox.Relay(db, cache, chaos, interval=0.1)`: `async run()` (loop), `async tick()` (one delivery attempt for every pending row not already in flight; ack only when `deliver` returns True)

Behaviour: a read hit that is not a tombstone returns it; otherwise read the database, `await chaos.before_fill`, fill. `naive` and `expiry` delete through `chaos.spawn(chaos.deliver(...))`; `expiry` fills with TTL 10. `versioned` fills with `set_if_newer`; its write only writes the database with `outbox=True`, and the relay sends the tombstone.

- [ ] **Step 1:** Tests force the order with a `Gate(Chaos)` subclass whose `before_fill` sets `reading` and then waits on `release`:

```python
async def late_fill(name, db, cache):
    gate = Gate()
    s = make(name, db, cache, gate)
    reader = asyncio.create_task(s.read(1))
    await gate.reading.wait()
    await s.write(1, "new")
    if s.uses_outbox:
        await Relay(db, cache, gate).tick()
    await gate.drain()
    gate.release.set()
    await reader
    return await cache.get(1)

async def test_naive_goes_stale(db, cache):
    assert (await late_fill("naive", db, cache))["v"] == 1

async def test_versioned_rejects_late_fill(db, cache):
    assert (await late_fill("versioned", db, cache)) == {"v": 2, "tomb": True}

async def test_dropped_invalidation_is_retried(db, cache):
    chaos = Chaos(drop_p=1); chaos.faults = {"drop"}
    s = make("versioned", db, cache, chaos); relay = Relay(db, cache, chaos)
    await s.read(1); await s.write(1, "new"); await relay.tick()
    assert await db.pending()
    chaos.faults = set(); await relay.tick()
    assert not await db.pending() and (await s.read(1)) == (2, "new")
```

Also `test_naive_dropped_delete_stays_stale` (same drop setup, `naive`: after `drain()`, `read(1)` returns version 1) and `test_expiry_sets_ttl` (the filled key's Redis PTTL is between 0 and 10000).

- [ ] **Step 2:** Run `pytest tests/test_races.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement both files.
- [ ] **Step 4:** Run again. Expected: 5 passed.
- [ ] **Step 5:** Commit `"three cache strategies and outbox relay"`.

### Task 4: Checker

**Files:** Create `app/checker.py`, `tests/test_checker.py`

**Interfaces (Produces):** `checker.check(db, cache, grace: float = 3.0) -> list[int] | None`: stale keys, or None if either store is unreachable. Read the cache for all keys BEFORE reading the database, so a write in between looks fresh rather than stale.

- [ ] **Step 1:** Tests, each on key 1: `test_old_version_after_grace_is_stale` (cache v1, write, `grace=0` gives `[1]`); `test_fresh_write_not_reported` (same, default grace gives `[]`); `test_missing_and_tombstone_consistent` (`grace=0` gives `[]`); `test_unreachable_redis_returns_none` (`Cache("redis://localhost:1")` gives None).
- [ ] **Step 2:** Run `pytest tests/test_checker.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run again. Expected: 4 passed.
- [ ] **Step 5:** Commit `"staleness checker"`.

### Task 5: Simulation and traffic

**Files:** Create `app/sim.py`, `tests/test_sim.py`

**Interfaces (Produces):** `sim.Sim(db, cache, seed=1)`: `async start(strategy="naive")` (cancel all running work, reset both stores, reset counters and reseed, then run traffic, relay and a 0.5 s checker loop; guarded by an `asyncio.Lock`), `async stop()`, `set_faults(faults: set[str])`, `async stop_traffic_and_drain()` (stop the generator, then wait until in-flight work and the outbox are empty), `snapshot() -> dict` with keys `strategy, faults, stale, consistent_pct, reads, error`.

Traffic: 500 reads/s on random keys; 5 writes/s. One write in five is a burst: write, start a read of the same key, write again 50 ms later. That burst is what makes the late fill common enough to see. `set_faults` keeps the current data; `start` keeps the current faults.

`consistent_pct = 100 - len(stale)` with 100 keys; `stale=[]` and `consistent_pct=None` with `error` set when the checker returns None.

- [ ] **Step 1:** Tests (all four faults on):
  - `test_naive_goes_red`: run 10 s; `snapshot()["stale"]` is non-empty
  - `test_versioned_ends_clean`: run 10 s, `stop_traffic_and_drain()`, sleep 3.2 s; `check()` returns `[]`
  - `test_restart_discards_in_flight_work`: run 2 s, stop the generator, `start("versioned")`; after 2 s no cache entry has a version higher than its database row (an old fill would, because reset restarts versions at 1)
  - `test_concurrent_starts_leave_one_loop`: `gather` three `start` calls; the sim holds exactly one traffic task
- [ ] **Step 2:** Run `pytest tests/test_sim.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run again. Expected: 4 passed. If `test_naive_goes_red` is flaky, raise the burst share and record the value in the spec.
- [ ] **Step 5:** Commit `"simulation and traffic"`.

### Task 6: API and dashboard

**Files:** Create `app/main.py`, `app/static/index.html`, `tests/test_api.py`

**Interfaces:** Consumes `Sim`. Produces `GET /`, `GET /events` (SSE, one `snapshot()` as JSON every 0.5 s), `GET /snapshot`, `POST /strategy {"name"}`, `POST /chaos {"faults": [...]}`, `POST /reset`. Request models use `Literal` types. Compose publishes port 8000; `make up` and `make down`.

- [ ] **Step 1:** Tests: `test_snapshot_shape` (the six keys); `test_unknown_strategy_is_422` and `test_unknown_fault_is_422` (422 and `snapshot()` unchanged); `test_chaos_sets_faults`; `test_page_served` (body contains `Unleash chaos`).
- [ ] **Step 2:** Run `pytest tests/test_api.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement. Page as in the spec's sketch: strategy buttons, `Unleash chaos` / `Stop chaos`, four fault checkboxes, a 10×10 grid (green fine, red stale), `stale now`, `consistent`, `reads`, a canvas line chart of the last 240 snapshots, `Reset`. When `error` is set or the event stream drops, grey the grid, show the message and show `--` for the figure.
- [ ] **Step 4:** Run tests again. Expected: 5 passed.
- [ ] **Step 5:** `make up`, open `http://localhost:8000`. Verify: Naive with chaos shows red within 10 s; Versioned shows no lasting red over 60 s; `docker compose stop redis` greys the grid with an error; no console errors.
- [ ] **Step 6:** Commit `"live dashboard"`.

### Task 7: Report and README

**Files:** Create `scripts/report.py`, `README.md`, `tests/test_report.py`

**Interfaces:** `report.run(strategy: str, seconds: float) -> dict` with `strategy, peak_stale, avg_consistent_pct, stale_after_drain` (all faults on, seed 1; `stale_after_drain` is measured 3.2 s after draining). `make report` runs each strategy for 60 s and prints a Markdown table.

- [ ] **Step 1:** Test: `run("versioned", 5)` returns the four keys and `stale_after_drain == 0`.
- [ ] **Step 2:** Run `pytest tests/test_report.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement. README: the problem with the Meta link, how to run, the three strategies, the real `make report` output, and the limits (faults simulated in one process, one Redis node).
- [ ] **Step 4:** Run the full suite, then `make report`. Expected: all pass; `versioned` ends with 0 stale and `naive` does not.
- [ ] **Step 5:** Commit `"report and README"`.
