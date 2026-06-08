import Redis from "ioredis";
import { ulid } from "ulid";
import type { Job, JobOptions } from "./types.js";

/**
 * Skeleton Queue API. Real Lua-script-backed enqueue/move logic lands in the
 * next pass; for now this stores the job hash and pushes to the waiting list
 * via plain commands so the producer + worker topology can be exercised
 * end-to-end.
 */
export class Queue {
  readonly name: string;
  private readonly redis: Redis;

  constructor(name: string, opts: { redisUrl: string }) {
    this.name = name;
    this.redis = new Redis(opts.redisUrl);
  }

  private k(suffix: string): string {
    return `q:{${this.name}}:${suffix}`;
  }

  async enqueue<T>(name: string, data: T, opts: JobOptions = {}): Promise<Job<T>> {
    const job: Job<T> = {
      id: ulid(),
      name,
      data,
      attemptsMade: 0,
      // Spread first so explicit fields below win — otherwise an `undefined`
      // in the caller's `opts` would silently overwrite our defaults.
      opts: { ...opts, attempts: opts.attempts ?? 3, priority: opts.priority ?? 100 },
      enqueuedAt: Date.now(),
    };

    const key = this.k(`jobs:${job.id}`);
    await this.redis.hset(key, {
      payload: JSON.stringify(job),
      status: opts.delay ? "delayed" : "waiting",
    });

    if (opts.delay && opts.delay > 0) {
      await this.redis.zadd(this.k("delayed"), Date.now() + opts.delay, job.id);
    } else {
      await this.redis.zadd(this.k("waiting"), job.opts.priority, job.id);
    }
    return job;
  }

  async depth(): Promise<{ waiting: number; delayed: number; failed: number; dead: number }> {
    const [waiting, delayed, failed, dead] = await Promise.all([
      this.redis.zcard(this.k("waiting")),
      this.redis.zcard(this.k("delayed")),
      this.redis.zcard(this.k("failed")),
      this.redis.llen(this.k("dead")),
    ]);
    return { waiting, delayed, failed, dead };
  }

  async close(): Promise<void> {
    await this.redis.quit();
  }
}
