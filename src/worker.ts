import Redis from "ioredis";
import type { Job, JobHandler } from "./types.js";

export interface WorkerOptions {
  redisUrl: string;
  concurrency?: number;
  visibilityTimeoutMs?: number;
}

/**
 * Skeleton Worker. Real implementation will use a Lua script to atomically
 * pop from `waiting`, push to `active`, and set a visibility timestamp.
 * For now we use ZPOPMIN + plain status flip so the topology proves out.
 */
export class Worker<T = unknown> {
  private readonly redis: Redis;
  private readonly queue: string;
  private readonly concurrency: number;
  private readonly handler: JobHandler<T>;
  private running = true;

  constructor(queueName: string, handler: JobHandler<T>, opts: WorkerOptions) {
    this.queue = queueName;
    this.redis = new Redis(opts.redisUrl);
    this.concurrency = opts.concurrency ?? 1;
    this.handler = handler;
    void this.start();
  }

  private k(suffix: string): string {
    return `q:{${this.queue}}:${suffix}`;
  }

  private async start(): Promise<void> {
    const slots = Array.from({ length: this.concurrency }, (_, i) => this.loop(i));
    await Promise.all(slots);
  }

  private async loop(slot: number): Promise<void> {
    while (this.running) {
      const popped = await this.redis.zpopmin(this.k("waiting"), 1);
      if (!popped || popped.length === 0) {
        await sleep(200);
        continue;
      }
      const jobId = popped[0];
      if (!jobId) continue;

      const payload = await this.redis.hget(this.k(`jobs:${jobId}`), "payload");
      if (!payload) continue;
      const job = JSON.parse(payload) as Job<T>;

      try {
        await this.handler(job);
        await this.redis.hset(this.k(`jobs:${job.id}`), "status", "completed");
      } catch (err) {
        // eslint-disable-next-line no-console
        console.error(`[worker:${slot}] job ${job.id} failed`, err);
        await this.redis.hset(this.k(`jobs:${job.id}`), {
          status: "failed",
          lastError: err instanceof Error ? err.message : String(err),
        });
      }
    }
  }

  async close(): Promise<void> {
    this.running = false;
    await this.redis.quit();
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
