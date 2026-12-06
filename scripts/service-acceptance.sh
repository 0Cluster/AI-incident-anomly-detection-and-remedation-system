#!/usr/bin/env bash
# Service-discovery acceptance: one rootless Podman container and one
# transient user systemd unit are discovered, sampled, health-checked, and
# restart-tracked by the real node agent.
#
#   ./scripts/service-acceptance.sh
#
# Requires: podman (rootless), a user systemd session, python3, and a built
# node-agent (cargo build -p node-agent). It starts a temporary Podman API
# service if the socket is absent, and removes its container/unit on exit.
# Bounded runtime: ten one-second ticks plus orchestration, well under 5 min.
#
# Scope: this fixture covers discovery, mapping, metrics, health transitions,
# and restart detection. Incident creation, AI investigation, remote
# diagnostics, and root-cause assessment are covered by the fixture-backed
# Java/Python suites, not by this live process fixture.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${NODE_AGENT_BIN:-$ROOT/remote-agent/target/debug/node-agent}"
CONTAINER="capstone-acceptance-svc"
UNIT="capstone-acceptance-svc"
CONTAINER_PORT=18080
UNIT_PORT=18081
OUT="$(mktemp /tmp/service-acceptance-XXXXXX.jsonl)"
PODMAN_PID=""

cleanup() {
  podman rm -f "$CONTAINER" >/dev/null 2>&1 || true
  systemctl --user stop "$UNIT" >/dev/null 2>&1 || true
  if [ -n "$PODMAN_PID" ]; then
    kill "$PODMAN_PID" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [ ! -x "$BIN" ]; then
  echo "node-agent binary missing: $BIN" >&2
  echo "run: (cd remote-agent && cargo build -p node-agent)" >&2
  exit 2
fi
command -v podman >/dev/null || { echo "podman is required" >&2; exit 2; }
command -v systemd-run >/dev/null || { echo "systemd-run is required" >&2; exit 2; }
command -v python3 >/dev/null || { echo "python3 is required" >&2; exit 2; }

# 1. Local Podman API service used by container discovery.
if [ ! -S "${XDG_RUNTIME_DIR:-/run/user/$(id -u)}/podman/podman.sock" ]; then
  podman system service --time=0 >/tmp/podman-service.log 2>&1 &
  PODMAN_PID=$!
  for _ in $(seq 1 50); do
    [ -S "${XDG_RUNTIME_DIR:-/run/user/$(id -u)}/podman/podman.sock" ] && break
    sleep 0.2
  done
fi

# 2. One container with a listening TCP socket (busybox nc loop).
podman rm -f "$CONTAINER" >/dev/null 2>&1 || true
# A single long-lived process keeps the restart count meaningful.
podman run -d --name "$CONTAINER" --network=host \
  docker.io/library/redis:7.4.2-alpine \
  redis-server --port "$CONTAINER_PORT" --save '' --appendonly no >/dev/null

# 3. One transient user unit with a listening TCP socket.
systemctl --user stop "$UNIT" >/dev/null 2>&1 || true
systemd-run --user --unit="$UNIT" --collect \
  python3 -m http.server "$UNIT_PORT" --bind 127.0.0.1 >/dev/null
for _ in $(seq 1 50); do
  (timeout 1 bash -c "</dev/tcp/127.0.0.1/$UNIT_PORT") 2>/dev/null && break
  sleep 0.2
done

# 4. Observe twelve ticks: restart the unit (restart detection), then kill and
#    start the container (health down -> up).
"$BIN" watch --interval-ms 1000 --ticks 12 \
  --health "tcp:$CONTAINER_PORT" --health "tcp:$UNIT_PORT" >"$OUT" 2>/tmp/service-acceptance.err &
WATCH_PID=$!
sleep 2.5
systemctl --user restart "$UNIT"
sleep 2
podman kill "$CONTAINER" >/dev/null
sleep 3
podman start "$CONTAINER" >/dev/null
wait "$WATCH_PID"

# 5. Verify the captured ticks.
python3 - "$OUT" "$CONTAINER" "$UNIT" "$CONTAINER_PORT" "$UNIT_PORT" <<'PY'
import json
import sys
from pathlib import Path

path, container, unit = sys.argv[1], sys.argv[2], sys.argv[3]
container_port, unit_port = int(sys.argv[4]), int(sys.argv[5])
ticks = [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]
assert len(ticks) == 12, f"expected 12 ticks, got {len(ticks)}"

container_ids = {
    entry["service_id"]
    for tick in ticks
    for entry in tick["containers"]
    if entry["service_id"].startswith("container:")
}
assert container_ids, "container was never discovered"
container_service = sorted(container_ids)[0]

unit_found = any(
    entry["unit"] == f"{unit}.service"
    for tick in ticks
    for entry in tick["systemd_units"]
)
assert unit_found, f"unit {unit}.service was never discovered"

unit_service = f"unit:{unit}"
assert any(
    instance["service_id"] == unit_service
    for tick in ticks
    for instance in tick["services"]
), f"{unit_service} was never mapped"

samples = [
    sample
    for tick in ticks
    for sample in tick["samples"]
    if sample["service_id"] in {container_service, unit_service}
]
assert samples, "no metric samples for the fixture services"
assert any(sample["rss_kib"] for sample in samples), "no RSS samples"
assert any(sample["threads"] for sample in samples), "no thread samples"

restarts = {
    change["service_id"]: change["restarts"]
    for tick in ticks
    for change in tick["changes"]
}
# The unit is restarted between ticks, so the tracker sees a replacement
# process for an existing service and counts a restart.
assert restarts.get(unit_service, 0) >= 1, f"unit restart not detected: {restarts}"

statuses = [
    health["status"]
    for tick in ticks
    for health in tick["health"]
    if health["port"] == container_port
]
assert "up" in statuses, f"container never healthy: {statuses}"
assert "down" in statuses, f"container stop never detected: {statuses}"
after_down = statuses[statuses.index("down"):]
assert "up" in after_down, f"container health did not recover: {statuses}"
unit_statuses = [
    health["status"]
    for tick in ticks
    for health in tick["health"]
    if health["port"] == unit_port
]
assert "up" in unit_statuses, f"unit never healthy: {unit_statuses}"

print(json.dumps({
    "result": "pass",
    "ticks": len(ticks),
    "container_service": container_service,
    "unit_service": unit_service,
    "unit_restarts": restarts.get(unit_service, 0),
    "container_health": statuses,
    "unit_health": unit_statuses,
    "samples": len(samples),
}))
PY
echo "acceptance captured in $OUT"
