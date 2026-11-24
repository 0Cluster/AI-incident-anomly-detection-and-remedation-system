# Bounded HTTP ingestion check

A small, reproducible host-only check for the Day 2 ingestion service. It is not
a saturation or capacity benchmark. It sends real loopback HTTP requests using
`curl`, then reads the service's `/healthz` request metrics.

The script does not add a load-test framework. It uses only `curl`, `python3`,
and the already-built shaded JAR. A separate Python/`curl` process is started
for each request, so the client wall time and throughput include substantial
process-startup overhead. Use the service-side histogram for handler latency and
the HTTP status counts for correctness.

## Build and run

```bash
mvn clean verify
./tools/http-ingestion-benchmark/run.sh
```

The script starts the JAR on `127.0.0.1:18082`, performs a warmup, sends the
measured requests, reads `/healthz`, sends `SIGTERM`, and prints the results.
It fails if the service does not become ready or the JAR is missing.

On Day 3 the script explicitly sets `INGESTION_PERSISTENCE_ENABLED=false` and
`INGESTION_RATE_LIMIT_ENABLED=false`. It remains the historical Day 2 in-memory
admission check and does not require MySQL/Redis. It is not a Day 3 DB/Redis
benchmark.

## Options

Environment variables are read with these defaults:

| Variable | Default | Meaning |
|---|---:|---|
| `PORT` | `18082` | Loopback port for this run |
| `REQUESTS` | `300` | Measured event requests |
| `CONCURRENCY` | `16` | Parallel `curl` processes |
| `WARMUP` | `50` | Warmup event requests |
| `WARMUP_CONCURRENCY` | `8` | Parallel warmup processes |
| `QUEUE_CAPACITY` | `1000` | Service queue capacity |
| `WORKER_COUNT` | `4` | Service processing workers |
| `PROCESSING_DELAY_MS` | `0` | Placeholder processing delay |
| `HTTP_GRACE_SECONDS` | `2` | HTTP stop grace |
| `DRAIN_TIMEOUT_MS` | `5000` | Worker drain deadline |

Example staged run:

```bash
CONCURRENCY=8 REQUESTS=100 ./tools/http-ingestion-benchmark/run.sh
CONCURRENCY=16 REQUESTS=300 ./tools/http-ingestion-benchmark/run.sh
```

Increase concurrency only after the previous level has zero unexpected statuses
and zero rejected requests. Stop if the health response shows a growing queue,
in-flight handlers that do not return to zero, or `503` responses. This script
is intentionally bounded and is not a substitute for a sustained load test.

## Actual local run

Environment: OpenJDK `21.0.12.1`, Linux `7.2.9-zen1-1-zen x86_64`,
4 processors. Command:

```bash
./tools/http-ingestion-benchmark/run.sh
```

Observed on 2026-11-21:

```text
config: requests=300 concurrency=16 warmup=50@8 queue=1000 workers=4 processingDelayMs=0 port=18082
http_status_counts=202:300
curl_latency_ms min=1.064 p50=8.854 p95=17.644 p99=21.841 max=34.015
wall_seconds=1.008 measured_throughput_requests_per_second=297.5
server_metrics_after requestsReceived=350 requestsAdmitted=350 requestsRejected=0 bytesRead=62650 inFlightRequests=0
server_latency_histogram unit=microseconds count=350 meanMicros=4799.797 p50Micros=5000 p95Micros=10000 p99Micros=50000 overflowCount=0
server_exit_status=143
server shutdown: TERMINATED, remainingEvents=0, processed=350, failed=0
```

The server-side `requestsReceived` includes the 50 warmup requests and the 300
measured requests. The curl throughput number is not a service capacity claim:
starting 300 short-lived client processes dominates it. The histogram p50/p95/p99
values are bucket-resolution estimates, not exact interpolated percentiles.

## What this does not prove

- It does not prove 5,000 connections, 25,000 requests/second, or a p99 below
  45 ms.
- It does not saturate the queue or test sustained overload, reconnects, TLS,
  authentication, crash recovery, or multi-instance behavior.
- It uses one fixed event ID. With Day 3 persistence disabled for this check,
  there is no durable MySQL deduplication; repeated IDs are accepted, as in
  Day 2.
- The automated suite tests 32 concurrent HTTP requests. The manual run above
  tests 16 concurrent `curl` processes; no higher manual level was run.
