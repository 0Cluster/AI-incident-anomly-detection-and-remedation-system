#!/usr/bin/env bash
# Bounded host-only HTTP check for the Day 2 ingestion service.
#
# This is deliberately small: it is a reproducible admission-path check, not a
# saturation test. It uses the service's real JAR, real loopback sockets, curl,
# and Python 3 for percentile calculation. There is no load-test framework.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JAR="${ROOT}/services/ingestion-service/target/ingestion-service.jar"
PORT="${PORT:-18082}"
REQUESTS="${REQUESTS:-300}"
CONCURRENCY="${CONCURRENCY:-16}"
WARMUP="${WARMUP:-50}"
WARMUP_CONCURRENCY="${WARMUP_CONCURRENCY:-8}"
QUEUE_CAPACITY="${QUEUE_CAPACITY:-1000}"
WORKER_COUNT="${WORKER_COUNT:-4}"
PROCESSING_DELAY_MS="${PROCESSING_DELAY_MS:-0}"
HTTP_GRACE_SECONDS="${HTTP_GRACE_SECONDS:-2}"
DRAIN_TIMEOUT_MS="${DRAIN_TIMEOUT_MS:-5000}"

BASE="http://127.0.0.1:${PORT}"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ingestion-http-benchmark.XXXXXX")"
BODY="${WORK_DIR}/body.json"
RESULTS="${WORK_DIR}/results.txt"
LOG="${WORK_DIR}/service.log"
BEFORE="${WORK_DIR}/health-before.json"
AFTER="${WORK_DIR}/health-after.json"
SERVER_PID=""
trap 'if [ -n "${SERVER_PID}" ] && kill -0 "${SERVER_PID}" 2>/dev/null; then kill -TERM "${SERVER_PID}" 2>/dev/null || true; fi' EXIT

command -v curl >/dev/null || { echo "curl is required" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 is required" >&2; exit 2; }
[ -f "${JAR}" ] || {
  echo "missing ${JAR}; run: mvn clean verify" >&2
  exit 2
}

cat > "${BODY}" <<'JSON'
{
  "eventId": "evt-bench-1",
  "eventType": "payment.failed",
  "timestamp": "2026-11-16T12:00:00Z",
  "source": "checkout-api",
  "payload": {"amount": 42, "currency": "USD"}
}
JSON

echo "environment: $(uname -srm), processors=$(nproc), $(java -version 2>&1 | head -1)"
echo "config: requests=${REQUESTS} concurrency=${CONCURRENCY} warmup=${WARMUP}@${WARMUP_CONCURRENCY} queue=${QUEUE_CAPACITY} workers=${WORKER_COUNT} processingDelayMs=${PROCESSING_DELAY_MS} port=${PORT}"

INGESTION_PORT="${PORT}" \
INGESTION_QUEUE_CAPACITY="${QUEUE_CAPACITY}" \
INGESTION_WORKER_COUNT="${WORKER_COUNT}" \
INGESTION_PROCESSING_DELAY_MS="${PROCESSING_DELAY_MS}" \
INGESTION_HTTP_GRACE_SECONDS="${HTTP_GRACE_SECONDS}" \
INGESTION_DRAIN_TIMEOUT_MS="${DRAIN_TIMEOUT_MS}" \
INGESTION_PERSISTENCE_ENABLED=false \
INGESTION_RATE_LIMIT_ENABLED=false \
java -jar "${JAR}" >"${LOG}" 2>&1 &
SERVER_PID=$!

ready=false
for _ in $(seq 1 100); do
  if curl -fsS "${BASE}/healthz" >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 0.05
done
if [ "${ready}" != true ]; then
  echo "service did not become ready; log tail:" >&2
  tail -20 "${LOG}" >&2
  exit 1
fi
curl -fsS "${BASE}/healthz" > "${BEFORE}"

export BASE BODY
if [ "${WARMUP}" -gt 0 ]; then
  seq 1 "${WARMUP}" | xargs -P "${WARMUP_CONCURRENCY}" -I{} sh -c \
    'curl -sS --max-time 5 -o /dev/null -w "%{http_code} %{time_total}\n" \
       -X POST "$BASE/events" -H "Content-Type: application/json" --data-binary @"$BODY"' \
    > "${WORK_DIR}/warmup.txt"
fi

START_NS="$(date +%s%N)"
seq 1 "${REQUESTS}" | xargs -P "${CONCURRENCY}" -I{} sh -c \
  'curl -sS --max-time 5 -o /dev/null -w "%{http_code} %{time_total}\n" \
     -X POST "$BASE/events" -H "Content-Type: application/json" --data-binary @"$BODY"' \
  > "${RESULTS}"
END_NS="$(date +%s%N)"

curl -fsS "${BASE}/healthz" > "${AFTER}"

set +e
kill -TERM "${SERVER_PID}"
wait "${SERVER_PID}"
EXIT_STATUS=$?
set -e
SERVER_PID=""

python3 - "${RESULTS}" "${BEFORE}" "${AFTER}" "${START_NS}" "${END_NS}" "${EXIT_STATUS}" <<'PY'
import json
import math
import sys
from collections import Counter

results, before_path, after_path, start_ns, end_ns, exit_status = sys.argv[1:]
codes = Counter()
values = []
for line in open(results, encoding="utf-8"):
    parts = line.split()
    if len(parts) != 2:
        continue
    code, seconds = parts
    codes[code] += 1
    values.append(float(seconds))
values.sort()

def percentile(p):
    if not values:
        return 0.0
    return values[max(0, math.ceil(p * len(values)) - 1)]

wall_seconds = (int(end_ns) - int(start_ns)) / 1_000_000_000
throughput = len(values) / wall_seconds if wall_seconds > 0 else 0.0
print("http_status_counts=" + ",".join(f"{k}:{v}" for k, v in sorted(codes.items())))
print(f"curl_latency_ms min={values[0] * 1000:.3f} p50={percentile(0.50) * 1000:.3f} "
      f"p95={percentile(0.95) * 1000:.3f} p99={percentile(0.99) * 1000:.3f} "
      f"max={values[-1] * 1000:.3f}")
print(f"wall_seconds={wall_seconds:.3f} measured_throughput_requests_per_second={throughput:.1f}")

before = json.load(open(before_path, encoding="utf-8"))["requestMetrics"]
after = json.load(open(after_path, encoding="utf-8"))["requestMetrics"]
latency = after["requestLatency"]
print(f"server_metrics_after requestsReceived={after['requestsReceived']} "
      f"requestsAdmitted={after['requestsAdmitted']} requestsRejected={after['requestsRejected']} "
      f"bytesRead={after['bytesRead']} inFlightRequests={after['inFlightRequests']}")
print(f"server_latency_histogram unit={latency['unit']} count={latency['count']} "
      f"meanMicros={latency['meanMicros']:.3f} p50Micros={latency['p50Micros']} "
      f"p95Micros={latency['p95Micros']} p99Micros={latency['p99Micros']} "
      f"overflowCount={latency['overflowCount']}")
print(f"rejectionsByReason={json.dumps(after['rejectionsByReason'], separators=(',', ':'))}")
print(f"server_exit_status={exit_status}")
PY

echo "service_log=${LOG}"
echo "service_log_tail:"
tail -5 "${LOG}"
