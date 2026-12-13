# Stalewatch

Break a cache on purpose, watch it go stale, then watch a versioned strategy hold under the same
chaos. A live dashboard over Postgres and Redis, in Python (FastAPI, asyncio).

## Problem statement

> Deleting a cache key after a write is not enough. A late, reordered or lost message can leave the
> cache wrong indefinitely, with no error. Can we cause that on purpose, detect it, and survive it?

This wording is this project's own framing of the problem below.

## Where it comes from

- **Source:** Meta Engineering, [Cache made consistent](https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/),
  by Lu Pan, 8 June 2022.
- **How it was picked:** from a shortlist of real problems in the Netflix, Anthropic and Meta
  engineering blogs, chosen because it can be built in a week and broken on purpose, in the spirit
  of Netflix's Chaos Monkey.

## The problem Meta faced

Meta runs very large caches (TAO and Memcache). A cache fill that reads an old value can arrive
after the update that replaced it, and overwrite the newer value. The cache then disagrees with the
database indefinitely, which to a user can look like lost data. The post's example is messages for
one person ending up in two different regions.

Their answer, as the post describes it: measure inconsistency with a separate service (Polaris),
trace cache changes to find the root cause, and fix the bugs found. It reports that TAO's
consistency improved from 99.9999% to 99.99999999% over the years. It also discusses version fields
to stop old data overwriting new, and notes that they fail if the newer entry has been evicted.

## The race, reproduced here

"Delete the cache key after you write" is not enough. A slow cache fill can land *after* the
delete and put the old value back:

```mermaid
sequenceDiagram
    participant R as Reader
    participant C as Cache
    participant D as Database
    participant W as Writer
    R->>C: get k (miss)
    R->>D: read k, gets v1
    W->>D: write k = v2
    W->>C: delete k (nothing there yet)
    R->>C: fill k = v1 (late)
    Note over C,D: cache holds v1, database holds v2
```

A dropped delete ends the same way. Nothing errors, and readers keep getting old data.

This is a variation of the post's example: there the writer's update sets the new value in the cache,
here it deletes the key.

## How this project solves it

| Problem | What the Versioned strategy does |
|---|---|
| A late fill puts an old value back | Every entry carries a version, and an older version cannot overwrite a newer one |
| A delete leaves no version to compare against | Invalidation leaves a versioned marker (a tombstone, 60 s) instead of deleting |
| An invalidation message is lost | The write and its message are saved together in a database outbox, and retried until delivered |
| Nobody notices stale data | A checker compares the cache with the database every 0.5 s and the dashboard shows each stale key |

## What comes from Meta and what is ours

| Part | Origin |
|---|---|
| The stale-cache race, and using versions against it | Meta's post |
| A separate consistency checker | Inspired by Polaris, much simpler: it scans 100 keys and allows 3 s |
| Tombstones, the retrying outbox | This project's design |
| The four faults, the three-way comparison, the dashboard | This project |

This is a small simulation on one machine. It does not measure Meta's systems, reproduce the
specific production bug in the post, or implement Meta's tracing.

## Demo

[![Watch the demo video](docs/media/04-naive.png)](docs/media/stalewatch-demo.mp4)

[Watch the video](docs/media/stalewatch-demo.mp4) (105 s, no sound).

| | |
|---|---|
| **The problem**<br>![The problem](docs/media/01-problem.png) | **How it works**<br>![How it works](docs/media/02-how-it-works.png) |
| **The four faults**<br>![The four faults](docs/media/03-faults.png) | **Naive under chaos**<br>![Naive under chaos](docs/media/04-naive.png) |
| **Expiry under chaos**<br>![Expiry under chaos](docs/media/05-expiry.png) | **Versioned under chaos**<br>![Versioned under chaos](docs/media/06-versioned.png) |
| **How versioned solves it**<br>![How versioned solves it](docs/media/07-fix.png) | **Redis stopped: no figure**<br>![Redis stopped: no figure](docs/media/08-redis-down.png) |
| **Results**<br>![Results](docs/media/09-results.png) | **Tests**<br>![Tests](docs/media/10-tests.png) |

## Run it

Needs Docker with Compose, and `make`.

```sh
make up                           # http://localhost:8000
STALEWATCH_PORT=8080 make up      # if 8000 is taken
make down
```

## Try it

1. The dashboard starts on **Naive**. Press **Unleash chaos**. Within seconds, squares turn red.
2. Switch to **Expiry**. Red squares still appear, but they clear.
3. Switch to **Versioned**. Same traffic, same fault settings, and the grid should stay green.
4. Tick or untick individual faults to see what each one does.

Each square is one of 100 keys. Switching strategy, or **Reset**, resets the database and cache
and keeps your fault settings.

## Three strategies

| Strategy | What it does |
|---|---|
| Naive | Read through the cache. Delete the key after a write. |
| Expiry | Naive, plus a 10 s TTL on every fill. Staleness is bounded, not prevented. |
| Versioned | A cache write applies only if its version is newer, or if it is a value replacing a tombstone of the same version. Invalidation leaves a versioned tombstone (60 s), so a late fill has something to lose against. Invalidations go through a database outbox and are retried until delivered. |

Versioning handles late and reordered messages. It cannot handle a message that never arrives,
which is what the outbox is for.

## Results

Output of `make report`: each strategy for 60 s, all four faults on, seed 1.

| Strategy | Peak stale keys | Average consistent | Stale after drain |
|---|---:|---:|---:|
| naive | 24 | 83.8% | 20 |
| expiry | 9 | 96.3% | 2 |
| versioned | 0 | 100.0% | 0 |

- **Stale** means the cache holds an older version than the database and that write is more than
  3 s old. A missing entry or a tombstone counts as consistent.
- **Stale after drain** is measured after traffic stops, queued invalidations are delivered and a
  further 3.2 s passes. Expiry can still have stale keys then, because their 10 s TTL has not run out.
- Runs depend on timing, so expect similar figures, not identical ones.

## How the test is set up

- **Traffic:** 500 reads/s and 5 writes/s over 100 keys. One write in five is a burst: a read
  starts, and a second write follows 50 ms later. So the database sees about 6 writes/s. The burst
  is there to provoke the race.
- **Faults:**

  | Fault | Effect |
  |---|---|
  | `fill` | Pause up to 0.5 s between reading the database and filling the cache |
  | `delay` | Hold an invalidation up to 0.5 s |
  | `reorder` | Hold every other invalidation: each held one waits until the next, for any key, has been sent (0.5 s at most) |
  | `drop` | Lose an invalidation, with probability 0.3 |

  `delay` and `reorder` can stack, holding one message for up to 1.0 s.

- **Same conditions:** every strategy gets identical traffic and fault probabilities from the same
  seed. That does not mean each write meets the same fault: the versioned strategy retries, and
  every retry draws new fault values.
- **Checker:** every 0.5 s it reads all 100 cache entries, then the database.

## Development

```sh
make test      # full test suite
make report    # the results table, about 3 minutes
```

Both use the same Postgres and Redis as the dashboard, and reset them, so **both stop the app
first**. Run `make up` again afterwards. Do not run them side by side, or with the app started
during a run.

The tests force each race in a fixed order (`tests/test_races.py`). The code is in `app/`:
`strategies.py`, `cache.py` (the compare-and-set script), `outbox.py`, `chaos.py`, `checker.py`
and `sim.py`.

## Limits

- Faults are simulated inside one process, not on a real network.
- On a busy machine a store call can exceed its 1 to 2 s time limit. The dashboard then briefly shows
  "unreachable", and `make report` stops with that error; run it again.
- One Redis node: no replication, failover or sharding.
- The design assumes Redis does not lose or roll back data partially: an old snapshot or a restored
  replica would bring back old values that stay until the key is written again.
- Only cache fills and invalidations are disturbed, and only invalidations are ever lost.
- Versioned is not strong consistency. A read can still return the old value until the tombstone
  arrives, and the checker ignores anything younger than 3 s.
- The tombstone only protects while it lives: a fill delayed by more than 60 s could get through.
