export interface JobOptions {
  delay?: number;        // ms to wait before becoming available
  priority?: number;     // lower = higher priority
  attempts?: number;     // max retry attempts (default 3)
  backoff?: { type: "fixed" | "exponential"; delayMs: number };
}

export interface Job<T = unknown> {
  id: string;
  name: string;
  data: T;
  attemptsMade: number;
  opts: Required<Pick<JobOptions, "attempts" | "priority">> & JobOptions;
  enqueuedAt: number;
}

export type JobHandler<T = unknown> = (job: Job<T>) => Promise<void>;
