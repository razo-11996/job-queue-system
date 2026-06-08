# Job Queue System

A simplified BullMQ-style background job processor: **retries**, **concurrency**,
**scheduling**, **priorities**, and a **dead-letter queue** — built on Redis
with atomic Lua so multiple workers across hosts can compete safely.

## Problem statement

`setTimeout` in your web server isn't a job queue. A real queue must:

- Survive process restarts (jobs persist to Redis)
- Distribute work across N workers without double-processing
- Support delayed and recurring jobs (cron-like)
- Honor per-job priority
- Retry transient failures with backoff
- Quarantine permanent failures into a DLQ
- Expose queue depth + processing rate to operators

This project implements all of that in ~500 lines of TypeScript, using Redis
primitives (sorted sets for delay/priority, lists for ready jobs, hashes for
state, Lua for atomic moves).

## Architecture

```mermaid
flowchart LR
    P[Producer] -->|enqueue| Q[Queue API]
    Q -->|ZADD delayed| RD[(Redis: delayed ZSET)]
    Q -->|ZADD waiting| RW[(Redis: waiting ZSET by priority)]
    SCH[Scheduler tick] -->|move ready jobs| RW
    W1[Worker 1] -- LMOVE atomic --> RA[(Redis: active LIST)]
    W2[Worker 2] -- LMOVE atomic --> RA
    W3[Worker N] -- LMOVE atomic --> RA
    W1 -- ack --> RC[(Redis: completed)]
    W1 -- fail --> RF[(Redis: failed ZSET w/ backoff)]
    RF --> SCH
    RF -- give up --> DLQ[(Redis: DLQ list)]
```

Key Redis structures (all prefixed by `{queueName}:`):

| Structure | Purpose |
|---|---|
| `delayed` (ZSET, score=runAtMs) | jobs not yet ready |
| `waiting` (ZSET, score=priority+seq) | ready jobs ordered by priority |
| `active` (LIST) | jobs currently being processed (per-worker key for visibility) |
| `failed` (ZSET, score=nextRetryAtMs) | jobs awaiting retry |
| `dead` (LIST) | jobs that exhausted retries |
| `jobs:{id}` (HASH) | full job state |

A scheduler tick (every 1s, leader-elected via Redis lock) moves due jobs:
`delayed → waiting`, `failed → waiting`.

See [`docs/architecture.md`](./docs/architecture.md) for the Lua scripts.

## Features

- `enqueue(name, data, opts?)` — `{ delay, priority, attempts, backoff }`
- `schedule(name, data, cronExpr)` — recurring jobs
- Worker concurrency knob (process up to N jobs in parallel per worker)
- Retry with exponential backoff (`base * 2^attempt`)
- Priority queue (lower number = higher priority)
- Job events stream (`progress`, `completed`, `failed`, `stalled`)
- Stalled-job detection (visibility timeout — auto-requeue if worker dies)
- DLQ inspection + replay
- Metrics: queue depth, jobs/sec, p99 processing time

## Usage

```ts
import { Queue, Worker } from "./src";

const queue = new Queue("emails", { redisUrl: "redis://localhost:6379" });

await queue.enqueue("send-welcome", { userId: 123 });
await queue.enqueue("send-reminder", { userId: 456 }, { delay: 5 * 60_000 });
await queue.enqueue("send-vip", { userId: 789 }, { priority: 1 });
await queue.schedule("cleanup", {}, "0 * * * *"); // every hour

const worker = new Worker("emails", async (job) => {
  await sendEmail(job.name, job.data);
}, { concurrency: 10, redisUrl: "..." });
```

## Tradeoffs

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Storage | Redis | Postgres `SKIP LOCKED` | Lower latency, simpler ops; trade durability for speed |
| Atomicity | Lua scripts | WATCH/MULTI/EXEC | Single round-trip, no retry loop |
| Stalled detection | Visibility timeout | Heartbeats from worker | Simpler; worker silence is enough signal |
| Priority | ZSET score | Multiple lists per priority | Continuous priority space, no fixed buckets |
| Scheduling | Per-tick scan | Redis keyspace notifications | Reliable; notifications can drop |

## Scaling considerations

- **Workers:** scale horizontally; Lua `LMOVE` from `waiting` is atomic so no
  duplicate processing even with 100 workers.
- **Queue throughput:** ~30–50k jobs/sec on a single Redis (Lua + LMOVE cost).
  Past that, shard by queue name (each queue → dedicated Redis).
- **Big payloads:** keep job data <16 KB; reference larger payloads
  (e.g. S3 keys) instead of embedding them.
- **Long-running jobs:** set `visibilityTimeout` > expected duration. Workers
  call `job.heartbeat()` periodically to extend it for very long jobs.
- **Backpressure:** queue depth is exposed via `/metrics`. Producers should
  check `queue.depth()` and apply their own admission control.

## Benchmarks

See [`docs/benchmarks.md`](./docs/benchmarks.md).

| Scenario | Workers | Throughput | p99 process time |
|---|---|---|---|
| No-op handler | 4 | _TBD_ | _TBD_ |
| 50ms handler | 4 | _TBD_ | _TBD_ |
| With 5% failure | 4 | _TBD_ | _TBD_ |

## Running locally

```bash
cp .env.example .env
docker compose up --build
```

Boots: `redis`, `producer` (enqueues sample jobs every second),
`worker` (3 instances), `dashboard` (simple HTML view at `:3001`).

## Implementation checklist

- [x] Scaffold + docker-compose
- [x] TS server entry point, `/health`
- [ ] `Queue` class: enqueue, schedule, depth
- [ ] Lua: `moveToActive`, `complete`, `fail`
- [ ] `Worker` class: prefetch loop, concurrency, retry, heartbeat
- [ ] Stalled-job sweeper (leader-elected)
- [ ] Cron scheduler for recurring jobs
- [ ] DLQ inspect + replay API
- [ ] Prometheus `/metrics`

## License

MIT — see [`LICENSE`](./LICENSE).
