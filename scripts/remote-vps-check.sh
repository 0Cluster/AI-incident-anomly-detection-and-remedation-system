#!/usr/bin/env bash
# Remote-host (VPS/KVM) verification for the capstone workspace.
#
# Run from the repository root on the target host:
#   ./scripts/remote-vps-check.sh
#   ./scripts/remote-vps-check.sh --release     # also measure release binaries
#
# It builds and tests only this repository's code. It needs no root, starts no
# listeners on public interfaces, and makes no system changes. The Rust build
# requires `protoc`. Java and Python suites run only when their tools exist.
#
# The report is written to /tmp and echoed. Copy it back to the development
# host; nothing in this script contacts a remote service.
set -euo pipefail

RELEASE=0
for argument in "$@"; do
  case "$argument" in
    --release) RELEASE=1 ;;
    -h|--help)
      sed -n '2,16p' "$0"
      exit 0
      ;;
    *)
      echo "unknown argument: $argument" >&2
      exit 2
      ;;
  esac
done

REPORT="/tmp/capstone-vps-report-$(date -u +%Y%m%dT%H%M%SZ).txt"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

main() {
  echo "== capstone remote-host check =="
  echo "report: $REPORT"
  echo "started: $(date -u +%FT%TZ)"
  echo
  echo "-- host --"
  uname -a
  echo "cpus: $(nproc)"
  (free -m || true) | sed -n '1,3p'
  df -h "$ROOT" | sed -n '1,2p'
  echo
  echo "-- toolchain --"
  for tool in rustc cargo protoc java mvn python3; do
    if command -v "$tool" >/dev/null 2>&1; then
      printf '%-8s %s\n' "$tool" "$("$tool" --version 2>&1 | head -1)"
    else
      printf '%-8s %s\n' "$tool" "MISSING"
    fi
  done
  echo

  echo "-- Rust workspace --"
  cd "$ROOT/remote-agent"
  cargo fmt --all --check && echo "fmt: PASS"
  cargo clippy --workspace --all-targets -- -D warnings
  echo "clippy: PASS"
  local test_log
  test_log="$(mktemp)"
  cargo test --workspace 2>&1 | tee "$test_log"
  local passed
  passed="$(grep -E '^test result: ok\.' "$test_log" | sed -E 's/.*ok\. ([0-9]+) passed.*/\1/' | paste -sd+ | bc)"
  echo "rust tests passed: ${passed:-0}"
  rm -f "$test_log"

  cargo build --workspace
  echo
  echo "-- one-shot resource use (debug) --"
  for operation in host.uptime.inspect host.cpu.inspect host.memory.inspect; do
    python3 scripts/measure-resources.py \
      ./target/debug/node-agent --operation "$operation"
  done
  echo
  echo "-- idle serve (debug, 8 s) --"
  python3 scripts/measure-serve-idle.py ./target/debug/node-agent

  if [ "$RELEASE" = 1 ]; then
    cargo build --release --workspace
    echo
    echo "-- one-shot resource use (release) --"
    for operation in host.uptime.inspect host.cpu.inspect host.memory.inspect; do
      python3 scripts/measure-resources.py \
        ./target/release/node-agent --operation "$operation"
    done
    echo
    echo "-- idle serve (release, 8 s) --"
    python3 scripts/measure-serve-idle.py ./target/release/node-agent
  fi

  echo
  echo "-- per-process network caveat --"
  echo "/proc/<pid>/net/dev is per network namespace, not per process."
  echo "On a single-tenant VPS with only the agent running it is a fair upper"
  echo "bound; with other services it is not attributable. A true per-process"
  echo "measurement needs eBPF or a dedicated network namespace."

  cd "$ROOT"
  echo
  echo "-- Java --"
  if command -v mvn >/dev/null 2>&1 && command -v java >/dev/null 2>&1; then
    mvn -q test
    echo "java suite: PASS (see surefire reports for counts)"
  else
    echo "java suite: SKIPPED (mvn/java missing)"
  fi

  echo
  echo "-- Python --"
  if [ -x "$ROOT/services/ai-analyst/.venv/bin/python" ]; then
    ( cd "$ROOT/services/ai-analyst" && .venv/bin/python -m pytest -q )
    echo "python suite: PASS"
  elif command -v python3 >/dev/null 2>&1; then
    echo "python suite: SKIPPED (no services/ai-analyst/.venv; create it first)"
  else
    echo "python suite: SKIPPED (python3 missing)"
  fi

  echo
  echo "finished: $(date -u +%FT%TZ)"
}

main 2>&1 | tee "$REPORT"
