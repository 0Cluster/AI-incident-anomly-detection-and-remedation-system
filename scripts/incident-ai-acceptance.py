#!/usr/bin/env python3
"""Closed-loop incident -> AI -> approved job -> remote execution acceptance.

Starts real local processes with no broker or database:

  1. ingestion-service with in-memory incidents, Kafka/persistence/Redis off
  2. ai-analyst with the mock provider and hash embeddings
  3. operations-service with the incident and AI adapters pointed at them
  4. the real Rust control plane, unprivileged node agent, and helper

It creates and transitions an incident, reads it back through the operations
facade (list/detail/timeline), runs an AI investigation, reads the persisted
findings back, submits and approves a `service.restart` job, queues the same
job identity into the execution plane, lets the real agent execute it through
the helper, records an explicit post-execution verification, and resolves the
incident with that verification as evidence. Tenant isolation is checked for
incidents, investigations, and the resolved incident.

The helper is unprivileged in this fixture and executes a compiled fake
`systemctl` that reports `active` for `is-active`; the real systemctl path is
covered by the helper's own unit tests and the KVM acceptance run. The audit
chain is re-hashed here, so the evidence reference is derived from a verified
record rather than a claimed one.

Requires: Java 21, built service jars, the ai-analyst virtualenv, and the
debug Rust binaries. Build them with:

  mvn -q -DskipTests package -pl services/ingestion-service,services/operations-service -am
  cargo build -p ops-control -p node-agent -p ops-helper

This is a local integration fixture, not a production deployment.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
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
OPS_CONTROL = ROOT / "remote-agent/target/debug/ops-control"
NODE_AGENT = ROOT / "remote-agent/target/debug/node-agent"
OPS_HELPER = ROOT / "remote-agent/target/debug/ops-helper"
TOKEN = "acceptance-token-0123456789"
TENANT = "tenant-a"
RESTART_UNIT = "capstone-demo.service"
ZERO_HASH = "0" * 64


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


def stop_one(process: subprocess.Popen[bytes], handle: Any) -> None:
    if process.poll() is None:
        try:
            os.killpg(os.getpgid(process.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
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


def canonical_parameter_hash(arguments: dict[str, Any]) -> str:
    encoded = json.dumps(arguments, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def run_json(command: list[str], *, cwd: Path = ROOT, timeout: float = 60.0) -> dict[str, Any]:
    completed = subprocess.run(
        command,
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    require(
        completed.returncode == 0,
        f"{command[0]} failed ({completed.returncode}): {completed.stderr.strip()}",
    )
    try:
        return json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        raise AssertionError(f"{command[0]} returned non-JSON: {completed.stdout}") from error


def wait_for_path(path: Path, *, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return
        time.sleep(0.05)
    raise AssertionError(f"{path} did not appear")


def wait_for_log(path: Path, marker: str, *, timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if marker in path.read_text(encoding="utf-8", errors="replace"):
                return
        except FileNotFoundError:
            pass
        time.sleep(0.05)
    raise AssertionError(f"log {path} never contained {marker!r}: {tail(path)}")


def compile_fake_systemctl(directory: Path) -> Path:
    rustc = shutil.which("rustc")
    require(rustc is not None, "rustc is required to build the fake systemctl fixture")
    source = directory / "fake_systemctl.rs"
    binary = directory / "fake_systemctl"
    source.write_text(
        "use std::env;\n"
        "fn main() {\n"
        "    let args: Vec<String> = env::args().collect();\n"
        "    if args.len() >= 2 && args[1] == \"is-active\" {\n"
        "        println!(\"active\");\n"
        "    }\n"
        "}\n",
        encoding="utf-8",
    )
    completed = subprocess.run(
        [rustc, "-O", "-o", str(binary), str(source)],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    require(completed.returncode == 0, f"fake systemctl build failed: {completed.stderr}")
    return binary


def verified_helper_audit(path: Path, job_id: str) -> str:
    """Re-hash the helper audit chain and return the matching record hash."""
    previous = ZERO_HASH
    matched = ""
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError as error:
        raise AssertionError(f"helper audit {path} is missing") from error
    for line in lines:
        if not line.strip():
            continue
        record = json.loads(line)
        require(record.get("schema_version") == 2, f"unexpected audit schema: {record}")
        require(record.get("prev_hash") == previous, "helper audit chain is broken")
        audit = record["audit"]
        canonical = [
            record["schema_version"],
            record["seq"],
            record["recorded_at_unix_ms"],
            record["prev_hash"],
            audit["request_id"],
            audit["operation_id"],
            audit["status"],
            audit["verification"],
            audit["error_code"],
        ]
        expected = hashlib.sha256(
            json.dumps(canonical, separators=(",", ":")).encode()
        ).hexdigest()
        require(record.get("hash") == expected, "helper audit record hash mismatch")
        if audit["request_id"] == job_id:
            require(audit["operation_id"] == "service.restart", "unexpected helper operation")
            require(audit["status"] == "completed", f"helper status: {audit['status']}")
            require(audit["verification"] == "verified", "helper verification was not verified")
            matched = record["hash"]
        previous = record["hash"]
    require(bool(matched), f"helper audit has no record for {job_id}")
    return matched


def main() -> int:
    for path, hint in (
        (INGESTION_JAR, "mvn -q -DskipTests package -pl services/ingestion-service -am"),
        (OPERATIONS_JAR, "mvn -q -DskipTests package -pl services/operations-service -am"),
        (AI_PYTHON, "create the ai-analyst virtualenv"),
        (OPS_CONTROL, "cargo build -p ops-control"),
        (NODE_AGENT, "cargo build -p node-agent"),
        (OPS_HELPER, "cargo build -p ops-helper"),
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

        arguments = {"unit": RESTART_UNIT}
        parameter_hash = canonical_parameter_hash(arguments)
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
                "arguments": arguments,
            },
        )
        require(status == 201, f"job submit returned {status}: {submitted}")
        require(submitted["job"]["state"] == "AWAITING_APPROVAL",
                f"job not awaiting approval: {submitted}")
        require(submitted["job"]["request"]["arguments"] == arguments,
                f"job arguments were not preserved: {submitted}")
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

        status, mitigating = request(
            "POST", f"{ingestion}/api/v1/incidents/{incident_id}/transition",
            tenant=TENANT,
            body={
                "status": "MITIGATING",
                "actor": "operator-2",
                "expected_version": transitioned["incident"]["version"],
                "evidence_ref": f"job:{job_id}:authorized",
            },
        )
        require(status == 200, f"incident mitigating transition returned {status}: {mitigating}")
        require(mitigating["incident"]["status"] == "MITIGATING",
                f"incident not MITIGATING: {mitigating}")
        mitigating_version = mitigating["incident"]["version"]

        # Queue the same approved identity into the execution plane. The Rust
        # policy independently authorizes it and signs the execution grant; the
        # Java facade remains the human approval gate.
        control_dir = logs / "control"
        control_dir.mkdir()
        control_port = free_port()
        control_api_port = free_port()
        queued_init = run_json([
            str(OPS_CONTROL), "init",
            "--dir", str(control_dir),
            "--tenant", TENANT,
            "--host", "host-1",
            "--environment", "prod",
            "--agent-id", "agent-1",
            "--server-name", "127.0.0.1",
            "--agent-endpoint", f"https://127.0.0.1:{control_port}",
            "--agent-bind", f"127.0.0.1:{control_port}",
            "--api-bind", f"127.0.0.1:{control_api_port}",
            "--operation", "host.uptime.inspect",
            "--helper-operations", "service.restart",
            "--helper-socket", str(control_dir / "helper.sock"),
        ])
        require("service.restart" in queued_init["operations"],
                f"control plane did not register service.restart: {queued_init}")

        queued = run_json([
            str(OPS_CONTROL), "queue",
            "--dir", str(control_dir),
            "--job-id", job_id,
            "--operation", "service.restart",
            "--arguments", json.dumps(arguments, separators=(",", ":")),
            "--playbook-version", "1",
        ])
        require(queued["queued"] == job_id, f"control plane used a different job id: {queued}")
        require(queued["parameter_hash"] == parameter_hash,
                f"parameter hash mismatch: {queued['parameter_hash']} != {parameter_hash}")

        fake_systemctl = compile_fake_systemctl(logs)
        grant = json.loads((control_dir / "grant-public.json").read_text(encoding="utf-8"))
        helper_socket = control_dir / "helper.sock"
        audit_path = logs / "helper-audit.jsonl"
        processes.append(start(
            "ops-helper",
            [
                str(OPS_HELPER), "serve",
                "--socket", str(helper_socket),
                "--audit", str(audit_path),
                "--allowed-uid", str(os.getuid()),
                "--trusted-key-id", grant["key_id"],
                "--trusted-key-hex", grant["public_key_hex"],
                "--systemctl", str(fake_systemctl),
                "--allow-restart-units", RESTART_UNIT,
            ],
            cwd=ROOT,
            env={},
            log=logs / "helper.log",
        ))
        wait_for_path(helper_socket)

        control_log = logs / "control.log"
        serve = start(
            "ops-control",
            [str(OPS_CONTROL), "serve", "--dir", str(control_dir)],
            cwd=ROOT,
            env={},
            log=control_log,
        )
        processes.append(serve)
        wait_for_log(control_log, "serving_agent_transport")

        agent = start(
            "node-agent",
            [
                str(NODE_AGENT), "serve",
                "--config", "agent.json",
                "--max-results", "1",
                "--max-sessions", "1",
            ],
            cwd=control_dir / "agent",
            env={},
            log=logs / "agent.log",
        )
        processes.append(agent)
        agent_process, _ = agent
        try:
            agent_process.wait(timeout=90)
        except subprocess.TimeoutExpired as error:
            raise AssertionError(
                f"node-agent did not finish: {tail(logs / 'agent.log')}"
            ) from error
        require(agent_process.returncode == 0,
                f"node-agent failed: {tail(logs / 'agent.log')}")

        # The agent exits only after the server acknowledged its result. Stop
        # the control-plane process so the same store can be reopened for the
        # explicit verification step.
        serve_process, serve_handle = serve
        stop_one(serve_process, serve_handle)
        require(serve_process.returncode is not None, "ops-control did not stop")

        jobs = run_json([str(OPS_CONTROL), "jobs", "--dir", str(control_dir)])
        executed = next(item for item in jobs["jobs"] if item["job_id"] == job_id)
        require(executed["state"] == "Verifying",
                f"job did not reach Verifying: {executed}")

        audit_hash = verified_helper_audit(audit_path, job_id)
        evidence_ref = f"job:{job_id}:helper-audit:{audit_hash[:16]}"
        verified = run_json([
            str(OPS_CONTROL), "verify",
            "--dir", str(control_dir),
            "--job-id", job_id,
            "--outcome", "succeeded",
            "--evidence-ref", evidence_ref,
        ])
        require(verified["state"] == "succeeded", f"verification failed: {verified}")
        jobs_after = run_json([str(OPS_CONTROL), "jobs", "--dir", str(control_dir)])
        final_job = next(item for item in jobs_after["jobs"] if item["job_id"] == job_id)
        require(final_job["state"] == "Succeeded", f"job not succeeded: {final_job}")

        status, resolved = request(
            "POST", f"{ingestion}/api/v1/incidents/{incident_id}/transition",
            tenant=TENANT,
            body={
                "status": "RESOLVED",
                "actor": "operator-2",
                "expected_version": mitigating_version,
                "evidence_ref": evidence_ref,
            },
        )
        require(status == 200, f"incident resolution returned {status}: {resolved}")
        require(resolved["incident"]["status"] == "RESOLVED",
                f"incident not RESOLVED: {resolved}")
        require(resolved["incident"]["evidence_ref"] == evidence_ref,
                f"incident evidence mismatch: {resolved}")
        require(resolved["incident"].get("resolved_at"), "incident has no resolved_at")

        status, final_timeline = request(
            "GET", f"{ingestion}/api/v1/incidents/{incident_id}/timeline", tenant=TENANT)
        require(status == 200, f"final timeline returned {status}: {final_timeline}")
        require(any(event.get("to_status") == "RESOLVED"
                    and event.get("evidence_ref") == evidence_ref
                    for event in final_timeline["events"]),
                "final timeline missing the resolution evidence")

        status, _ = request(
            "GET", f"{operations}/api/v1/incidents/{incident_id}", tenant="tenant-b")
        require(status == 404, f"tenant-b read the resolved incident: {status}")

        summary = {
            "incident_id": incident_id,
            "incident_status": resolved["incident"]["status"],
            "timeline_events": len(final_timeline["events"]),
            "investigation_status": stored["status"],
            "investigation_root_cause": stored["root_cause"],
            "ai_states": len(states),
            "job_id": job_id,
            "job_state": approved["state"],
            "execution_state": executed["state"],
            "final_job_state": final_job["state"],
            "verification_evidence": evidence_ref,
            "helper_audit_hash": audit_hash,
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
