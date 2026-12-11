#!/usr/bin/env python3
"""Live AI -> MCP evidence acceptance over loopback.

Starts the real Rust control plane and agent, then points the Python AI analyst
at the real `ops-mcp` stdio gateway. The investigation must read its service,
host, metric and health evidence from the authenticated control API rather than
from request fixtures. One operator-configured log source is tailed by the
agent, stored by the control plane, and read back through `services.logs`.

Processes started (all loopback, no root, no broker, no database):

  1. `ops-control init` + `serve` with a temporary CA and operator token
  2. `node-agent serve` reporting discovered services over mTLS and tailing
     one bounded log source from an operator-owned JSON file
  3. `ops-mcp` spawned by the AI analyst over stdio
  4. `ai-analyst` with `AI_ANALYST_SERVICE_MCP_JSON` set

Requirements: built Rust binaries (`cargo build -p ops-control -p node-agent
-p ops-mcp`) and the ai-analyst virtualenv. It prints a JSON summary and exits
non-zero on the first failed assertion.

This is a local process fixture. It does not claim a production deployment.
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
BIN = ROOT / "remote-agent" / "target" / "debug"
OPS_CONTROL = BIN / "ops-control"
NODE_AGENT = BIN / "node-agent"
OPS_MCP = BIN / "ops-mcp"
AI_DIR = ROOT / "services" / "ai-analyst"
AI_PYTHON = AI_DIR / ".venv" / "bin" / "python"
TOKEN = "live-evidence-token-0123456789"
TENANT = "tenant-a"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def request(
    method: str,
    url: str,
    *,
    tenant: str | None = None,
    token: str | None = None,
    body: dict[str, Any] | None = None,
    timeout: float = 15.0,
) -> tuple[int, Any]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Accept": "application/json"}
    if tenant:
        headers["X-Tenant-Id"] = tenant
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw) if raw else None
        except json.JSONDecodeError:
            return error.code, raw.decode("utf-8", "replace")
    if not raw:
        return response.status, None
    try:
        return response.status, json.loads(raw)
    except json.JSONDecodeError:
        return response.status, raw.decode("utf-8", "replace")


def start(
    name: str,
    command: list[str],
    *,
    cwd: Path,
    log: Path,
    env: dict[str, str] | None = None,
) -> tuple[subprocess.Popen[bytes], Any]:
    handle = log.open("wb")
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env={**os.environ, **(env or {})},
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


def tail(path: Path, lines: int = 30) -> str:
    try:
        content = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except FileNotFoundError:
        return "<missing log>"
    return "\n".join(content[-lines:])


def mcp_call(endpoint: str, token_file: Path, name: str, arguments: dict[str, Any]) -> Any:
    lines = [
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "live-evidence", "version": "0"},
                },
            }
        ),
        json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            }
        ),
    ]
    completed = subprocess.run(
        [
            str(OPS_MCP),
            "--endpoint",
            endpoint,
            "--token-file",
            str(token_file),
            "--tenant",
            TENANT,
        ],
        check=False,
        input="\n".join(lines) + "\n",
        text=True,
        capture_output=True,
        timeout=20,
    )
    if completed.returncode != 0:
        raise AssertionError(f"ops-mcp failed: {completed.stderr.strip()}")
    responses = [json.loads(line) for line in completed.stdout.splitlines() if line.strip()]
    require(len(responses) >= 2, "ops-mcp returned no tool response")
    result = responses[1].get("result") or {}
    require(not result.get("isError"), f"{name} returned an MCP error")
    content = result.get("content") or []
    require(content and isinstance(content[0].get("text"), str), f"{name} returned no text")
    return json.loads(content[0]["text"])


def wait_for_services(
    endpoint: str, token_file: Path, log: Path, timeout: float = 90.0
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        try:
            payload = mcp_call(endpoint, token_file, "services.list", {})
            services = payload.get("services")
            if isinstance(services, list) and services:
                for service in services[:8]:
                    service_id = service.get("service_id")
                    if not isinstance(service_id, str):
                        continue
                    metrics = mcp_call(
                        endpoint,
                        token_file,
                        "services.metrics",
                        {"service_id": service_id, "limit": 5},
                    ).get("metrics")
                    if isinstance(metrics, list) and metrics:
                        return {"services": len(services), "sample_service": service_id}
                last = f"{len(services)} services but no metric sample yet"
            else:
                last = "no services reported yet"
        except Exception as error:  # noqa: BLE001 - readiness polling only
            last = str(error)
        time.sleep(0.5)
    raise AssertionError(f"live services/metrics did not appear: {last}\n{tail(log)}")


def wait_for_logs(
    endpoint: str, token_file: Path, service_id: str, marker: str, timeout: float = 60.0
) -> None:
    deadline = time.monotonic() + timeout
    last = "no attempt"
    while time.monotonic() < deadline:
        try:
            payload = mcp_call(
                endpoint, token_file, "services.logs", {"service_id": service_id, "limit": 8}
            )
            lines = payload.get("lines")
            if isinstance(lines, list) and any(
                isinstance(line, dict) and marker in str(line.get("line", "")) for line in lines
            ):
                return
            last = f"no marker in {len(lines) if isinstance(lines, list) else 0} lines"
        except Exception as error:  # noqa: BLE001 - readiness polling only
            last = str(error)
        time.sleep(0.5)
    raise AssertionError(f"log evidence for {service_id} did not appear: {last}")


def main() -> int:
    for path, hint in (
        (OPS_CONTROL, "cargo build -p ops-control"),
        (NODE_AGENT, "cargo build -p node-agent"),
        (OPS_MCP, "cargo build -p ops-mcp"),
        (AI_PYTHON, "create the ai-analyst virtualenv"),
    ):
        if not path.exists():
            print(f"missing {path}; {hint}", file=sys.stderr)
            return 2

    workspace = Path(tempfile.mkdtemp(prefix="live-mcp-evidence-"))
    processes: list[tuple[subprocess.Popen[bytes], Any]] = []
    agent_port, api_port, ai_port = free_port(), free_port(), free_port()
    endpoint = f"http://127.0.0.1:{api_port}"
    token_file = workspace / "operator.token"

    try:
        initialized = subprocess.run(
            [
                str(OPS_CONTROL),
                "init",
                "--dir",
                str(workspace),
                "--tenant",
                TENANT,
                "--host",
                "host-1",
                "--environment",
                "local",
                "--agent-id",
                "agent-1",
                "--server-name",
                "127.0.0.1",
                "--agent-bind",
                f"127.0.0.1:{agent_port}",
                "--api-bind",
                f"127.0.0.1:{api_port}",
                "--operation",
                "host.uptime.inspect",
            ],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        require(
            initialized.returncode == 0,
            f"ops-control init failed: {initialized.stderr.strip()}",
        )
        require(token_file.exists(), "operator token was not written")

        control_proc = start(
            "ops-control",
            [str(OPS_CONTROL), "serve", "--dir", str(workspace)],
            cwd=ROOT,
            log=workspace / "ops-control.log",
        )
        processes.append(control_proc)
        agent_dir = workspace / "agent"
        agent_proc = start(
            "node-agent",
            [str(NODE_AGENT), "serve", "--config", "agent.json"],
            cwd=agent_dir,
            log=workspace / "node-agent.log",
        )
        processes.append(agent_proc)
        first = wait_for_services(endpoint, token_file, workspace / "node-agent.log")

        # The log source must name a discovered service. Discover it first, then
        # stop both processes: logout enrollment is single-use and the `enroll`
        # subcommand needs the exclusive control-store lock. Reissuing the token
        # and restarting is the same operator flow used after a TTL expiry.
        stop([agent_proc, control_proc])
        processes.remove(agent_proc)
        processes.remove(control_proc)
        enrolled = subprocess.run(
            [str(OPS_CONTROL), "enroll", "--dir", str(workspace)],
            cwd=ROOT,
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        require(
            enrolled.returncode == 0,
            f"ops-control enroll failed: {enrolled.stderr.strip()}",
        )

        log_service_id = first["sample_service"]
        demo_log = workspace / "demo-app.log"
        demo_log.write_text("demo log line: worker healthy\n", encoding="utf-8")
        sources_file = workspace / "log-sources.json"
        sources_file.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "allowed_roots": [str(workspace)],
                    "sources": [{"service_id": log_service_id, "path": str(demo_log)}],
                }
            ),
            encoding="utf-8",
        )
        agent_config = agent_dir / "agent.json"
        document = json.loads(agent_config.read_text(encoding="utf-8"))
        document["log_sources_path"] = str(sources_file)
        agent_config.write_text(json.dumps(document), encoding="utf-8")

        processes.append(
            start(
                "ops-control",
                [str(OPS_CONTROL), "serve", "--dir", str(workspace)],
                cwd=ROOT,
                log=workspace / "ops-control.log",
            )
        )
        processes.append(
            start(
                "node-agent",
                [str(NODE_AGENT), "serve", "--config", "agent.json"],
                cwd=agent_dir,
                log=workspace / "node-agent.log",
            )
        )
        readiness = wait_for_services(endpoint, token_file, workspace / "node-agent.log")
        require(
            readiness["sample_service"] == log_service_id,
            "service identity changed across the agent restart",
        )
        wait_for_logs(
            endpoint,
            token_file,
            log_service_id,
            "demo log line: worker healthy",
        )

        mcp_document = {
            "command": str(OPS_MCP),
            "args": [
                "--endpoint",
                endpoint,
                "--token-file",
                str(token_file),
                "--tenant",
                TENANT,
            ],
            "env": {"PATH": "/usr/bin:/bin"},
            "cwd": str(ROOT),
        }
        processes.append(
            start(
                "ai-analyst",
                [
                    str(AI_PYTHON),
                    "-m",
                    "uvicorn",
                    "ai_analyst.main:app",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(ai_port),
                    "--log-level",
                    "warning",
                ],
                cwd=AI_DIR,
                log=workspace / "ai.log",
                env={
                    "AI_ANALYST_AUTH_TOKEN": TOKEN,
                    "AI_ANALYST_AUTH_TENANT": TENANT,
                    "AI_ANALYST_LLM_PROVIDER": "mock",
                    "AI_ANALYST_EMBEDDING_PROVIDER": "hash",
                    "AI_ANALYST_SERVICE_MCP_JSON": json.dumps(mcp_document),
                },
            )
        )

        deadline = time.monotonic() + 60
        last = "no attempt"
        while time.monotonic() < deadline:
            try:
                status, _ = request("GET", f"http://127.0.0.1:{ai_port}/healthz", timeout=1)
                if 200 <= status < 300:
                    break
                last = f"HTTP {status}"
            except Exception as error:  # noqa: BLE001 - readiness polling only
                last = str(error)
            time.sleep(0.2)
        else:
            raise AssertionError(f"ai-analyst did not become ready: {last}")

        status, investigated = request(
            "POST",
            f"http://127.0.0.1:{ai_port}/v1/operations/investigate",
            token=TOKEN,
            body={
                "incident_id": "inc-live-mcp",
                "summary": "live evidence from the control plane",
                "evidence": [
                    {
                        "statement": "an operator observed rising RSS",
                        "source": "operator",
                        "confidence": "medium",
                    }
                ],
            },
        )
        require(status == 200, f"investigation returned {status}: {investigated}")
        require(investigated.get("service_evidence") == "live", "evidence was not live")
        summary = investigated.get("service_evidence_summary") or {}
        require(summary.get("services", 0) >= 1, f"no live services: {summary}")
        require(summary.get("hosts", 0) >= 1, f"no live hosts: {summary}")
        require(summary.get("metrics", 0) >= 1, f"no live metrics: {summary}")
        require(summary.get("logs", 0) >= 1, f"no live log evidence: {summary}")

        events = {event.get("code"): event.get("data") for event in investigated["trace"]}
        require("service_evidence" in events, "workflow recorded no service evidence")
        require(events["service_evidence"]["trusted"] is False, "service evidence was trusted")
        require(
            events["service_evidence"].get("logs", 0) >= 1,
            "workflow trace recorded no log evidence",
        )
        require("host_evidence" in events, "workflow recorded no host evidence")
        require(events["host_evidence"]["trusted"] is False, "host evidence was trusted")

        print(
            json.dumps(
                {
                    "evidence": "live",
                    "discovered_services": readiness["services"],
                    "sample_service": readiness["sample_service"],
                    "log_evidence_service": log_service_id,
                    "summary": summary,
                    "workflow_state": investigated.get("status"),
                    "trace_id": investigated.get("trace_id"),
                    "logs": str(workspace),
                },
                indent=2,
            )
        )
        return 0
    except Exception as error:  # noqa: BLE001 - print diagnostics then fail
        print(f"FAILED: {error}", file=sys.stderr)
        for log in sorted(workspace.glob("*.log")):
            print(f"\n--- {log.name} (tail) ---\n{tail(log)}", file=sys.stderr)
        return 1
    finally:
        stop(processes)


if __name__ == "__main__":
    sys.exit(main())
