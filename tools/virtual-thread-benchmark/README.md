# Virtual-thread vs platform-thread benchmark

A standalone Java 21 microbenchmark with no external dependencies. It runs the
same blocking task (`Thread.sleep`) with:

- a fixed platform-thread pool, and
- one virtual thread per task.

## What it measures

Latency is measured from a common run start, before task submission, to task
completion:

- platform mode includes queue wait because the fixed pool can only run
  `platformThreads` tasks at once;
- virtual mode includes virtual-thread creation and scheduling.

This is an **end-to-end task latency** for sleep-based work. It is not a pure
CPU benchmark and not an HTTP service load test.

The tool reports:

- wall time and throughput;
- p50, p95, and p99 task latency;
- process CPU time and CPU/wall percentage (can exceed 100% across cores);
- approximate heap delta (no forced GC);
- peak platform JVM threads (virtual threads are not counted by the JVM thread
  MXBean);
- observed virtual/platform task counts.

## Run

```bash
./run.sh
```

Options:

```text
--tasks <n>             tasks per run (default: 20000)
--block-ms <n>          Thread.sleep duration per task (default: 10)
--platform-threads <n>  fixed pool size for platform mode (default: 200)
--runs <n>              measured runs per mode (default: 3)
--warmup <n>            warmup runs per mode (default: 1)
--help                  show help
```

Example:

```bash
./run.sh --tasks=20000 --block-ms=10 --platform-threads=200 --runs=3 --warmup=1
```

## Actual results

Run on 2026-11-16 with Java 21.0.12.1 on a 4-core Linux host:

```text
warmup platform run=1 wall=1063.6 ms throughput=18805 tasks/s
warmup virtual  run=1 wall=299.7 ms throughput=66726 tasks/s
```

| Mode | Run | Wall ms | Throughput tasks/s | p50 ms | p95 ms | p99 ms | Process CPU s | CPU/wall % | Heap delta MiB | Peak JVM threads | Virtual tasks | Platform tasks |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| platform | 1 | 1093.2 | 18,295 | 573.70 | 1029.46 | 1070.65 | 0.800 | 73.2 | +17.1 | 211 | 0 | 20,000 |
| virtual | 1 | 156.7 | 127,612 | 135.68 | 156.19 | 156.51 | 0.450 | 287.1 | -19.7 | 11 | 20,000 | 0 |
| platform | 2 | 1060.1 | 18,867 | 546.18 | 1000.49 | 1040.90 | 0.710 | 67.0 | +6.5 | 211 | 0 | 20,000 |
| virtual | 2 | 85.8 | 233,002 | 59.88 | 85.05 | 85.54 | 0.260 | 302.9 | +21.8 | 11 | 20,000 | 0 |
| platform | 3 | 1070.7 | 18,679 | 540.90 | 996.98 | 1037.33 | 0.540 | 50.4 | -31.3 | 211 | 0 | 20,000 |
| virtual | 3 | 74.4 | 268,819 | 58.54 | 74.00 | 74.27 | 0.200 | 268.8 | +21.2 | 11 | 20,000 | 0 |

Medians:

| Mode | Median wall | Median throughput | Median p99 |
|---|---:|---:|---:|
| Platform pool (200 threads) | 1,070.7 ms | 18,679 tasks/s | 1,040.90 ms |
| Virtual thread per task | 85.8 ms | 233,002 tasks/s | 85.54 ms |

The first virtual run is slower than the later runs; this is shown rather than
hidden. It is consistent with JIT/class-loading/virtual-thread machinery
warming up, but this benchmark does not isolate those effects.

## Caveats

- Sleep-based work yields; virtual threads are a natural fit. CPU-bound work
  would produce a different result.
- The platform pool is deliberately fixed at 200 threads. A different pool
  size changes the queue-wait distribution.
- No service HTTP path, queue, or JSON parsing is involved.
- Heap deltas are approximate and can be negative because GC is not forced.
- A `SIGKILL`/hard crash is irrelevant to this tool; it has no durable state.
- Use a real load-testing tool before making service-level throughput claims.
