import express from "express";
import client from "prom-client";
import { Queue } from "./queue.js";

const port = Number(process.env.PORT ?? 3001);
const queueName = process.env.QUEUE_NAME ?? "demo";
const redisUrl = process.env.REDIS_URL ?? "redis://localhost:6379";

const app = express();
const queue = new Queue(queueName, { redisUrl });

const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });
const depthGauge = new client.Gauge({
  name: "queue_depth",
  help: "Current queue depth",
  labelNames: ["state"] as const,
  registers: [registry],
});

app.get("/health", (_req, res) => res.json({ status: "ok", queue: queueName }));

app.get("/depth", async (_req, res) => {
  const d = await queue.depth();
  res.json(d);
});

app.get("/metrics", async (_req, res) => {
  const d = await queue.depth();
  depthGauge.set({ state: "waiting" }, d.waiting);
  depthGauge.set({ state: "delayed" }, d.delayed);
  depthGauge.set({ state: "failed" }, d.failed);
  depthGauge.set({ state: "dead" }, d.dead);
  res.setHeader("Content-Type", registry.contentType);
  res.send(await registry.metrics());
});

app.listen(port, () => {
  // eslint-disable-next-line no-console
  console.log(`job-queue server listening on :${port}`);
});
