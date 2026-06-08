# Benchmarks — Job Queue System

## Methodology

- Single Redis (local), 1 producer, N workers (each `concurrency=10`)
- Two handler profiles:
  - **no-op:** measures queue overhead only
  - **50ms sleep:** measures realistic worker throughput
- 60s sustained run, queue depth measured at end (should be ≈ 0)

## Results

| Workers | Handler | Throughput (jobs/s) | p99 process time | Stalled |
|---|---|---|---|---|
| 1 | no-op | _TBD_ | _TBD_ | _TBD_ |
| 4 | no-op | _TBD_ | _TBD_ | _TBD_ |
| 4 | 50ms | _TBD_ | _TBD_ | _TBD_ |
| 4 | 50ms + 5% fail | _TBD_ | _TBD_ | _TBD_ |
