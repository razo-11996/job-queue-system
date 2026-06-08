import { Worker } from "./worker.js";

const queueName = process.env.QUEUE_NAME ?? "demo";

const worker = new Worker(
  queueName,
  async (job) => {
    // eslint-disable-next-line no-console
    console.log(`[${process.pid}] processing`, job.id, job.name);
    await sleep(50);
  },
  {
    redisUrl: process.env.REDIS_URL ?? "redis://localhost:6379",
    concurrency: Number(process.env.WORKER_CONCURRENCY ?? 10),
    visibilityTimeoutMs: Number(process.env.VISIBILITY_TIMEOUT_MS ?? 30000),
  },
);

const shutdown = async (signal: string): Promise<void> => {
  // eslint-disable-next-line no-console
  console.log(`[${process.pid}] received ${signal}, shutting down`);
  await worker.close();
  process.exit(0);
};
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
