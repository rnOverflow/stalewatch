# Stalewatch: break a cache, watch it survive

## Intent
A week-sized portfolio project built around a real problem from Meta's "Cache made consistent" post
(https://engineering.fb.com/2022/06/08/core-infra/cache-made-consistent/): a late cache fill can
overwrite a newer invalidation and leave stale data behind. A chaos layer provokes this on purpose,
a checker (modelled on Meta's Polaris) finds the stale keys, and a live dashboard shows it for a video.
Purpose (assumed): portfolio and demo.

## Goals
- Make stale data appear reliably when chaos is on.
- Show it live, then show the fix holding under the same chaos.
- Runs with one command on a laptop with Docker.

## Non-goals
- Not a reusable library for other apps.
- No cloud deployment, auth, or multi-node cache.
- Not a copy of Polaris or TAO, only the idea.

## Anti-goals
- A rigged demo. Strategies must face identical traffic and faults.
- A checker that reports false stale keys.

## Approaches
- A. Script with before/after report: quickest, weak on video.
- B. Live dashboard: fits a week, demoable. **Chosen.**
- C. Tool that attacks any app's cache code: most original, too risky for a week.

## How it works
One Python 3.12 service (FastAPI, asyncio) plus Postgres and Redis, all in Docker Compose.

- **Data:** 100 items in Postgres, each with `value`, `version`, `updated_at`.
- **Traffic:** a built-in generator, mostly reads with steady writes, from a fixed random seed.
- **Chaos layer:** sits inside the service between the app and Redis. Each fault has its own switch:
  - slow fill (pause between reading the database and filling the cache)
  - delayed invalidation
  - reordered invalidations
  - dropped invalidation
- **Checker:** a key is stale when the cache holds a version older than the database's and that
  database write is more than 3 s old. A missing entry or a tombstone counts as consistent.
  Injected delays stay well under 3 s, so normal lag is not reported.

### Three strategies, switchable live
| Strategy | Behaviour | Expected under chaos |
|---|---|---|
| Naive | read through the cache; delete the key after a write | stale keys build up and stay until that key is written again |
| Expiry | naive plus a 10 s time-to-live | stale keys appear, then clear |
| Versioned | cache writes apply only if the version is newer; invalidation leaves a versioned tombstone; invalidations go through a database outbox that retries until delivered | no lasting stale keys |

Versioning alone handles late and reordered messages but not dropped ones, which is why the outbox
is part of the third strategy. The tombstone matters: after a plain delete there is no version left
to reject a late fill. Tombstones live 60 s, far longer than any injected delay.

## Dashboard
A single plain HTML page, no front-end build, updated by server-sent events.

    [Naive | Expiry | Versioned]   [UNLEASH CHAOS]   faults: [x]fill [x]delay [x]reorder [x]drop
    100 squares, one per key: green = fine, red = stale
    stale now: 14     consistent: 86.0%     reads: 12,403
    consistency over time: line chart, last 2 minutes

"Consistent" means the share of the 100 keys that are not stale at the latest check.
    [Reset]

Switching strategy resets data and cache so results are not carried over.

## Report
`make report` runs each strategy against the same seed and faults and prints a comparison table for
the README.

## Errors
If Postgres or Redis is unreachable, the dashboard says so and the checker reports no figure
rather than "100% consistent".

## Testing
- Each race reproduced in a test with a forced order (no reliance on timing luck):
  stale under Naive, correct under Versioned.
- Checker tests: no stale report for fresh writes, missing keys or tombstones.
- One end-to-end run: chaos on, Versioned, traffic stopped and queues drained, zero stale keys.

## Left to the builder
File layout, styling, traffic rates and fault probabilities (tune so Naive shows red within seconds).

## Limits to state in the README
The faults are simulated inside one process, not on a real network, and there is one Redis node.
