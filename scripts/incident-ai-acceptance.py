#!/usr/bin/env python3
"""Live incident -> AI investigation acceptance over HTTP.

Starts three real local processes with no broker or database:

  1. ingestion-service with in-memory incidents, Kafka/persistence/Redis off
  2. ai-analyst with the mock provider and hash embeddings
  3. operations-service with the incident and AI adapters pointed at them

It then creates and transitions an incident, reads it back through the
operations facade (list/detail/timeline), runs an AI investigation, reads the
persisted findings back, checks tenant isolation, and exercises the
control-plane approval path. It prints a short JSON summary and exits non-zero
on the first failed assertion.

Requires: Java 21, built service jars, and the ai-analyst virtualenv. Build the
jars with:

  mvn -q -DskipTests package -pl services/ingestion-service,services/operations-service -am

This is a local integration fixture, not a production deployment or a claim
that the remote agent executed anything.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
INGESTION_JAR = ROOT / "services/ingestion-service/target/ingestion-service.jar"
OPERATIONS_JAR = ROOT / "services/operations-service/target/operations-service.jar"
AI_DIR = ROOT / "services/ai-analyst"
AI_PYTHON = AI_DIR / ".venv/bin/python"
TOKEN = "acceptance-token-0123456789"
TENANT = "tenant-a"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def request(
    method: str,
    url: str,
    *,
    tenant: str | None = None,
    token: str | None = None,
    operator: str | None = None,
    body: dict[str, Any] | None = None,
    timeout: float = 10.0,
) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Accept": "application/json"}
    if tenant:
        headers["X-Tenant-Id"] = tenant
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if operator:
        headers["X-Operator-Id"] = operator
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
            if not raw:
                return response.status, None
            try:
                return response.status, json.loads(raw)
            except json.JSONDecodeError:
                return response.status, raw.decode("utf-8", "replace")
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            parsed = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            parsed = raw.decode("utf-8", "replace")
        return error.code, parsed


def wait_for(url: str, *, tenant: str | None = None, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    last: str = "no attempt"
    while time.monotonic() < deadline:
        try:
            status, _ = request("GET", url, tenant=tenant, timeout=1.0)
            if 200 <= status < 300:
                return
            last = f"HTTP {status}"
        except Exception as error:  # noqa: BLE001 - readiness polling only
            last = str(error)
        time.sleep(0.2)
    raise AssertionError(f"{url} did not become ready: {last}")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def start(name: str, command: list[str], *, cwd: Path, env: dict[str, str],
          log: Path) -> tuple[subprocess.Popen[bytes], Any]:
    handle = log.open("wb")
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env={**os.environ, **env},
        stdout=handle,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    print(f"started {name} pid={process.pid} log={log}", flush=True)
    return process, handle


def stop(processes: list[tuple[subprocess.Popen[bytes], Any]]) -> None:
    for process, _ in processes:
        if process.poll() is not None:
            continue
        try:
            os.killpg(os.getpgid(process.pid), signal.SIGTERM)
        except ProcessLookupError:
            continue
    for process, handle in processes:
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(process.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)
        handle.close()


def tail(path: Path, lines: int = 20) -> str:
    try:
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except FileNotFoundError:
        return "<missing log>"
    return "\n".join(content[-lines:])


def main() -> int:
    for path, hint in (
        (INGESTION_JAR, "mvn -q -DskipTests package -pl services/ingestion-service -am"),
        (OPERATIONS_JAR, "mvn -q -DskipTests package -pl services/operations-service -am"),
        (AI_PYTHON, "create the ai-analyst virtualenv"),
    ):
        if not path.exists():
            print(f"missing {path}; {hint}", file=sys.stderr)
            return 2

    logs = Path(tempfile.mkdtemp(prefix="incident-ai-acceptance-"))
    processes: list[tuple[subprocess.Popen[bytes], Any]] = []
    ingestion_port, ai_port, operations_port = free_port(), free_port(), free_port()

    try:
        processes.append(start(
            "ingestion-service",
            ["java", "-jar", str(INGESTION_JAR)],
            cwd=ROOT,
            env={
                "INGESTION_PORT": str(ingestion_port),
                "INGESTION_KAFKA_ENABLED": "false",
                "INGESTION_CONSUMER_ENABLED": "false",
                "INGESTION_PERSISTENCE_ENABLED": "false",
                "INGESTION_RATE_LIMIT_ENABLED": "false",
            },
            log=logs / "ingestion.log",
        ))
        wait_for(f"http://127.0.0.1:{ingestion_port}/healthz")

        processes.append(start(
            "ai-analyst",
            [
                str(AI_PYTHON), "-m", "uvicorn", "ai_analyst.main:app",
                "--host", "127.0.0.1", "--port", str(ai_port),
                "--log-level", "warning",
            ],
            cwd=AI_DIR,
            env={
                "AI_ANALYST_AUTH_TOKEN": TOKEN,
                "AI_ANALYST_AUTH_TENANT": TENANT,
                "AI_ANALYST_LLM_PROVIDER": "mock",
                "AI_ANALYST_EMBEDDING_PROVIDER": "hash",
            },
            log=logs / "ai.log",
        ))
        wait_for(f"http://127.0.0.1:{ai_port}/healthz")

        processes.append(start(
            "operations-service",
            ["java", "-jar", str(OPERATIONS_JAR)],
            cwd=ROOT,
            env={
                "OPS_API_PORT": str(operations_port),
                "OPS_INCIDENT_URL": f"http://127.0.0.1:{ingestion_port}",
                "OPS_AI_INVESTIGATION_URL": f"http://127.0.0.1:{ai_port}",
                "OPS_AI_INVESTIGATION_TOKEN": TOKEN,
                "OPS_RATE_LIMIT_PER_MINUTE": "600",
                "OPS_RATE_LIMIT_BURST": "60",
            },
            log=logs / "operations.log",
        ))
        wait_for(f"http://127.0.0.1:{operations_port}/metrics")

        ingestion = f"http://127.0.0.1:{ingestion_port}"
        operations = f"http://127.0.0.1:{operations_port}"

        status, created = request(
            "POST", f"{ingestion}/api/v1/incidents", tenant=TENANT,
            body={
                "service_name": "checkout-api",
                "title": "cpu saturation on checkout-api",
                "severity": "SEV2",
                "dedupe_key": "acceptance-incident-1",
            },
        )
        require(status == 201, f"incident create returned {status}: {created}")
        incident = created["incident"]
        incident_id = incident["incident_id"]
        require(incident["status"] == "OPEN", f"incident not OPEN: {incident}")
        require(incident["version"] == 0, f"incident version not 0: {incident}")

        status, transitioned = request(
            "POST", f"{ingestion}/api/v1/incidents/{incident_id}/transition",
            tenant=TENANT,
            body={
                "status": "INVESTIGATING",
                "actor": "operator-1",
                "expected_version": 0,
                "evidence_ref": "metric:cpu.percent=95",
            },
        )
        require(status == 200, f"incident transition returned {status}: {transitioned}")
        require(transitioned["incident"]["status"] == "INVESTIGATING",
                f"incident not INVESTIGATING: {transitioned}")

        status, listed = request("GET", f"{operations}/api/v1/incidents", tenant=TENANT)
        require(status == 200, f"incident list via facade returned {status}: {listed}")
        require(any(item["incident_id"] == incident_id for item in listed["incidents"]),
                f"incident {incident_id} missing from facade list")

        status, detail = request(
            "GET", f"{operations}/api/v1/incidents/{incident_id}", tenant=TENANT)
        require(status == 200, f"incident detail via facade returned {status}: {detail}")
        require(detail["incident"]["incident_id"] == incident_id, "facade detail mismatch")

        status, timeline = request(
            "GET", f"{operations}/api/v1/incidents/{incident_id}/timeline", tenant=TENANT)
        require(status == 200, f"incident timeline via facade returned {status}: {timeline}")
        require(len(timeline["events"]) >= 2, f"timeline too short: {timeline}")
        require(any(event.get("evidence_ref") == "metric:cpu.percent=95"
                    for event in timeline["events"]),
                "timeline missing the transition evidence reference")

        status, isolated = request(
            "GET", f"{operations}/api/v1/incidents/{incident_id}", tenant="tenant-b")
        require(status == 404, f"tenant-b read an incident: {status} {isolated}")

        status, investigated = request(
            "POST", f"{operations}/api/v1/investigations", tenant=TENANT,
            body={
                "incident_id": incident_id,
                "summary": "cpu saturation on checkout-api after a traffic spike",
                "evidence": [
                    {
                        "statement": "cpu.percent 95 for 10 minutes on checkout-api",
                        "source": "metrics",
                        "confidence": "high",
                    },
                    {
                        "statement": "restart of the worker unit previously restored service",
                        "source": "incident-timeline",
                        "confidence": "medium",
                    },
                ],
            },
        )
        require(status == 200, f"investigation returned {status}: {investigated}")
        require(investigated.get("incident_id") == incident_id,
                f"investigation incident mismatch: {investigated}")
        # The Java boundary forwards incident id, summary, and evidence only.
        # The AI fixture therefore stops after root-cause assessment: it does
        # not receive a proposed operation, approval, or execution authority.
        require(investigated.get("status") == "insufficient_evidence",
                f"unexpected investigation status: {investigated}")
        require(investigated.get("root_cause") == "confirmed",
                f"unexpected root cause: {investigated}")
        ai_body = investigated.get("ai_body") or {}
        states = (ai_body.get("summary") or {}).get("states") or []
        for expected in (
            "COLLECT_INITIAL_EVIDENCE",
            "BUILD_HYPOTHESES",
            "ROOT_CAUSE_ASSESSMENT",
            "COMPLETE",
        ):
            require(expected in states, f"AI workflow did not reach {expected}: {states}")
        applied = ai_body.get("summary") or {}
        require(applied.get("grant_id") is None,
                "AI fixture issued a grant without an operator proposal")
        require(ai_body.get("trace_id"), "AI workflow returned no trace id")

        status, stored = request(
            "GET", f"{operations}/api/v1/investigations/{incident_id}", tenant=TENANT)
        require(status == 200, f"stored investigation returned {status}: {stored}")
        require(stored.get("status") == "insufficient_evidence",
                f"stored status mismatch: {stored}")
        require((stored.get("summary") or {}).get("ai_body"), "stored record lost the AI body")
        require(stored.get("trace_id"), "stored record lost the trace id")

        status, _ = request(
            "GET", f"{operations}/api/v1/investigations/{incident_id}", tenant="tenant-b")
        require(status == 404, f"tenant-b read an investigation: {status}")

        parameter_hash = "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        status, submitted = request(
            "POST", f"{operations}/api/v1/jobs", tenant=TENANT,
            body={
                "host_id": "host-1",
                "agent_id": "agent-1",
                "operation_id": "service.restart",
                "operation_version": 1,
                "parameter_hash": parameter_hash,
                "playbook_version": 1,
                "proposer": "acceptance-script",
            },
        )
        require(status == 201, f"job submit returned {status}: {submitted}")
        require(submitted["job"]["state"] == "AWAITING_APPROVAL",
                f"job not awaiting approval: {submitted}")
        job_id = submitted["job"]["job_id"]
        digest = submitted["request_digest"]

        status, approved = request(
            "POST", f"{operations}/api/v1/jobs/{job_id}/approve", tenant=TENANT,
            operator="operator-1",
            body={"approved": True, "reason": "acceptance", "expected_digest": digest},
        )
        require(status == 200, f"job approval returned {status}: {approved}")
        require(approved["state"] == "AUTHORIZED", f"job not authorized: {approved}")

        status, job_timeline = request(
            "GET", f"{operations}/api/v1/jobs/{job_id}/timeline", tenant=TENANT)
        require(status == 200, f"job timeline returned {status}: {job_timeline}")
        require(any(event["type"] == "grant_issued" for event in job_timeline["events"]),
                "job timeline missing grant_issued")

        summary = {
            "incident_id": incident_id,
            "incident_status": transitioned["incident"]["status"],
            "timeline_events": len(timeline["events"]),
            "investigation_status": stored["status"],
            "investigation_root_cause": stored["root_cause"],
            "ai_states": len(states),
            "job_id": job_id,
            "job_state": approved["state"],
            "tenant_isolation": "enforced",
            "logs": str(logs),
        }
        print(json.dumps(summary, indent=2))
        return 0
    except Exception as error:  # noqa: BLE001 - print diagnostics then fail
        print(f"FAILED: {error}", file=sys.stderr)
        for log in sorted(logs.glob("*.log")):
            print(f"\n--- {log.name} (tail) ---\n{tail(log)}", file=sys.stderr)
        return 1
    finally:
        stop(processes)


if __name__ == "__main__":
    sys.exit(main())
