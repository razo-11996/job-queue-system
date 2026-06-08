# Architecture — Job Queue System

## Why Redis (and not Postgres SKIP LOCKED, or Kafka)

| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Postgres `FOR UPDATE SKIP LOCKED` | Single source of truth; transactional | Higher latency; harder to scale to 50k/sec | Great for "boring" workloads |
| Kafka | Massive throughput; replayable log | Overkill for jobs; no per-message ack | Wrong tool for jobs |
| Redis + Lua | Sub-ms latency; rich primitives (ZSET, LIST, HASH) | Persistence depends on config | **Chosen** — best fit for this scale |

## Lua atomicity

The two operations that **must** be atomic:

1. **Move from waiting to active** (pop highest-priority job + set visibility deadline)
2. **Complete or fail** (remove from active, advance state)

Sketch of `moveToActive.lua`:

```lua
-- KEYS[1] = waiting ZSET, KEYS[2] = active HASH, KEYS[3] = job HASH prefix
-- ARGV[1] = now ms, ARGV[2] = visibility timeout ms, ARGV[3] = worker id

local popped = redis.call('ZPOPMIN', KEYS[1], 1)
if not popped or #popped == 0 then return nil end
local jobId = popped[1]
local deadlineMs = tonumber(ARGV[1]) + tonumber(ARGV[2])
redis.call('HSET', KEYS[2], jobId, ARGV[3] .. ':' .. deadlineMs)
return jobId
```

Real implementation also handles priority ties, rate-limited queues, and
returns the full job payload in one call.

## Sweeper (stalled jobs)

A leader-elected sweeper runs every 5s:

1. Scans `active` HASH for entries where `deadlineMs < now`.
2. Re-queues each into `waiting` with the same priority.
3. Increments a `stalled` counter (visible in `/metrics`).

Leader election: `SET sweeper:lock <pid> NX EX 10`, refreshed every 3s.
At most one sweeper runs across the cluster.

## Retry with backoff

On failure:

- `attemptsMade += 1`
- if `attemptsMade < attempts`: compute `nextRetryAt = now + base * 2^attempts`
  and ZADD into `failed`. Sweeper moves due jobs back to `waiting`.
- else: LPUSH to `dead` for human inspection.

## Priority

`waiting` is a ZSET scored by `priority * 1e13 + enqueueSeq`. The `enqueueSeq`
component (a monotonic counter) ensures FIFO order within a priority. ZPOPMIN
naturally returns the highest-priority oldest job.

## Operational concerns

- **AOF on:** for at-least-once delivery, run Redis with `appendonly yes`,
  `appendfsync everysec`. Trade ~1s of jobs on hard crash vs. 10× write cost
  of `appendfsync always`.
- **Hot-key:** the `waiting` ZSET for a single queue is the hot path. To go
  beyond ~50k jobs/sec, shard by queue name (each queue → dedicated Redis).
- **Tracing:** every job carries a `traceId` in its payload; the worker
  resumes the trace context when processing.
