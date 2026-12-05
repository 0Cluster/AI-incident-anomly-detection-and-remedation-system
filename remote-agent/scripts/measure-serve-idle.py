#!/usr/bin/env python3
"""Measure the idle `node-agent serve` process.

Starts the agent against a closed local endpoint so it stays in reconnect
backoff, samples RSS and CPU from /proc, then sends SIGTERM and checks that it
exits gracefully. Standard library only; no network listener, root, or
external service is used.
"""

from __future__ import annotations

import json
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

CLOCK_TICKS = os.sysconf("SC_CLK_TCK")
SECONDS = 8


def cpu_ticks(pid: int) -> int:
    fields = Path(f"/proc/{pid}/stat").read_text().split()
    return int(fields[13]) + int(fields[14])


def rss_kib(pid: int) -> int:
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    raise RuntimeError("VmRSS missing")


def main() -> int:
    binary = sys.argv[1] if len(sys.argv) > 1 else "./target/debug/node-agent"
    with tempfile.TemporaryDirectory(prefix="ops-idle-") as directory:
        root = Path(directory)
        subprocess.run(  # noqa: S603 - fixed local command
            [
                "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-keyout", str(root / "agent.key"), "-out", str(root / "agent.pem"),
                "-days", "1", "-subj", "/CN=agent-1",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True,
        )
        (root / "ca.pem").write_bytes((root / "agent.pem").read_bytes())
        (root / "enrollment.token").write_text("enr_" + "a" * 64 + "\n")
        config = {
            "schema_version": 1,
            "agent_id": "agent-1",
            "tenant_id": "tenant-a",
            "host_id": "host-1",
            "environment": "prod",
            "control_endpoint": "https://127.0.0.1:1",
            "ca_file": str(root / "ca.pem"),
            "certificate_file": str(root / "agent.pem"),
            "private_key_file": str(root / "agent.key"),
            "enrollment_token_file": str(root / "enrollment.token"),
            "trusted_grant_key_id": "key-1",
            "trusted_grant_public_key_hex": "ab" * 32,
            "max_concurrent_jobs": 4,
            "max_results_per_session": 100,
            "heartbeat_interval_ms": 5000,
            "reconnect_initial_ms": 1000,
            "reconnect_max_ms": 30000,
            "log_level": "error",
            "diagnostics": ["host.memory.inspect"],
        }
        config_path = root / "agent.json"
        config_path.write_text(json.dumps(config))
        process = subprocess.Popen(  # noqa: S603 - fixed local command
            [binary, "serve", "--config", str(config_path)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            time.sleep(1.0)
            start_ticks = cpu_ticks(process.pid)
            started = time.monotonic()
            samples: list[int] = []
            while time.monotonic() - started < SECONDS:
                samples.append(rss_kib(process.pid))
                time.sleep(0.5)
            elapsed = time.monotonic() - started
            used_ticks = cpu_ticks(process.pid) - start_ticks
            cpu_percent = 100.0 * used_ticks / CLOCK_TICKS / elapsed
            process.send_signal(signal.SIGTERM)
            try:
                exit_code = process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                exit_code = process.wait()
            print(
                json.dumps(
                    {
                        "binary": binary,
                        "mode": "serve (reconnect backoff, closed endpoint)",
                        "samples": len(samples),
                        "rss_kib_median": int(statistics.median(samples)),
                        "rss_kib_peak": max(samples),
                        "cpu_percent_avg": round(cpu_percent, 3),
                        "graceful_sigterm_exit": exit_code,
                        "idle_network": "not measured per process",
                        "duration_s": round(elapsed, 1),
                    }
                )
            )
            return 0 if exit_code == 0 else 1
        finally:
            if process.poll() is None:
                process.kill()


if __name__ == "__main__":
    raise SystemExit(main())
