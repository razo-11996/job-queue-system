import { Queue } from "./queue.js";

const queue = new Queue(process.env.QUEUE_NAME ?? "demo", {
  redisUrl: process.env.REDIS_URL ?? "redis://localhost:6379",
});

async function main(): Promise<void> {
  // eslint-disable-next-line no-console
  console.log("producer started; enqueuing one job per second");
  for (let i = 0; ; i++) {
    const job = await queue.enqueue("noop", { i, ts: Date.now() }, { priority: 100 });
    // eslint-disable-next-line no-console
    console.log("enqueued", job.id);
    await sleep(1000);
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

void main();
