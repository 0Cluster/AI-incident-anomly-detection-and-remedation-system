"""Offline tests for the MCP service-evidence bridge."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from mcp import StdioServerParameters

from ai_analyst.config import Settings
from ai_analyst.service_evidence import (
    MAX_ENTRIES,
    MAX_HEALTH_CHECKS,
    MAX_LOGS_PER_SERVICE,
    MAX_METRICS_PER_SERVICE,
    SnapshotServiceEvidence,
    anomaly_signals,
    build_service_mcp,
    fetch_service_evidence,
    health_signals,
    host_entries,
    log_signals,
    metric_signals,
    service_entries,
)

ROOT = Path(__file__).resolve().parents[1]


def server() -> StdioServerParameters:
    return StdioServerParameters(
        command=sys.executable,
        args=["-m", "tests.fixtures.service_mcp"],
        env={"PYTHONPATH": str(ROOT), "PATH": "/usr/bin:/bin"},
        cwd=str(ROOT),
    )


@pytest.mark.asyncio
@pytest.mark.mcp_transport
async def test_service_evidence_is_fetched_over_a_real_mcp_stdio_session() -> None:
    snapshot = await fetch_service_evidence(server(), host_id="host-1", timeout_seconds=8.0)
    assert isinstance(snapshot, SnapshotServiceEvidence)
    assert snapshot.source == "mcp:services.list+signals"
    entries = {entry["service_id"]: entry for entry in snapshot.entries}
    assert entries["unit:worker"]["state"] == "running"
    assert entries["unit:worker"]["instances"] == 2
    assert entries["unit:worker"]["rss_kib"] == 4096
    assert entries["unit:broken"]["state"] == "down"
    assert snapshot.services("host-1") == snapshot.entries
    assert snapshot.services("other-host") == ()
    assert snapshot.host_entries == ({"host_id": "host-1", "environment": "local", "agents": 1},)

    worker = entries["unit:worker"]
    assert worker["health"][0]["check_id"] == "tcp"
    assert worker["health"][0]["status"] == "up"
    assert worker["metrics"][0]["cpu_percent"] == pytest.approx(42.5)
    assert worker["metrics"][0]["rss_kib"] == 4096
    assert worker["anomalies"][0]["metric"] == "rss_kib"
    assert worker["logs"][0]["line"] == "connection refused to db"

    # A failed signal on one service is dropped without failing the snapshot.
    broken = entries["unit:broken"]
    assert broken["health"][0]["status"] == "down"
    assert "metrics" not in broken
    assert "anomalies" not in broken
    assert "logs" not in broken

    assert snapshot.summary() == {
        "source": "mcp:services.list+signals",
        "services": 2,
        "hosts": 1,
        "metrics": 1,
        "health": 2,
        "anomalies": 1,
        "logs": 1,
    }


@pytest.mark.asyncio
@pytest.mark.mcp_transport
async def test_a_missing_mcp_server_raises_and_the_endpoint_degrades() -> None:
    broken = StdioServerParameters(
        command="/nonexistent/ops-mcp",
        args=[],
        env=None,
        cwd=None,
    )
    # A missing server executable surfaces as a startup error the endpoint
    # catches and degrades to no evidence.
    with pytest.raises(FileNotFoundError):
        await fetch_service_evidence(broken, host_id="host-1", timeout_seconds=2.0)


def test_service_payload_is_validated_and_bounded() -> None:
    with pytest.raises(ValueError):
        service_entries([])
    with pytest.raises(ValueError):
        service_entries({"services": "nope"})
    assert service_entries({"services": []}) == ()
    assert service_entries({"services": [{"no_id": True}, 5]}) == ()

    health_down = {
        "service_id": "svc",
        "host_id": "host-1",
        "instance_count": 3,
        "total_rss_kib": 10,
        "health": [{"status": "down"}, {"status": "up"}],
    }
    entry = service_entries({"services": [health_down]})[0]
    assert entry["state"] == "down"
    assert entry["note"].startswith("fds=0 health_checks=2")

    many = {"services": [{"service_id": f"svc-{index}"} for index in range(300)]}
    assert len(service_entries(many)) == MAX_ENTRIES

    huge = {
        "service_id": "s" * 500,
        "host_id": "h" * 500,
        "instance_count": 10**30,
        "total_rss_kib": -5,
    }
    bounded = service_entries({"services": [huge]})[0]
    assert len(bounded["service_id"]) == 128
    assert len(bounded["host_id"]) == 128
    assert bounded["instances"] == 10**12
    assert bounded["rss_kib"] == 0


def test_signal_payloads_are_validated_and_bounded() -> None:
    assert health_signals({}) == ()
    assert health_signals({"health": "nope"}) == ()
    checks = health_signals(
        {
            "health": [
                {"check_id": "tcp", "status": "down", "fresh": True, "age_ms": 5},
                {"status": "up"},
                5,
            ]
        }
    )
    assert checks == (
        {
            "check_id": "tcp",
            "status": "down",
            "fresh": True,
            "age_ms": 5,
            "consecutive_failures": 0,
        },
    )
    many_checks = health_signals(
        {"health": [{"check_id": f"c{index}", "status": "up"} for index in range(50)]}
    )
    assert len(many_checks) == MAX_HEALTH_CHECKS

    assert metric_signals({}) == ()
    metrics = metric_signals(
        {
            "metrics": [
                {
                    "sampled_at_unix_ms": 10**30,
                    "cpu_percent": True,
                    "rss_kib": -5,
                    "threads": 4,
                    "fd_count": "9",
                }
            ]
        }
    )
    assert metrics == (
        {
            "sampled_at_unix_ms": 10**12,
            "cpu_percent": 0.0,
            "rss_kib": 0,
            "threads": 4,
            "fd_count": 0,
        },
    )
    many_metrics = metric_signals({"metrics": [{"rss_kib": index} for index in range(50)]})
    assert len(many_metrics) == MAX_METRICS_PER_SERVICE

    assert anomaly_signals({"anomalies": [{"value": 1}]}) == ()
    anomalies = anomaly_signals(
        {"anomalies": [{"metric": "cpu_percent", "value": 99.0, "baseline": 10.0}]}
    )
    assert anomalies[0]["metric"] == "cpu_percent"

    assert log_signals({}) == ()
    assert log_signals({"lines": "nope"}) == ()
    assert log_signals({"lines": [{"line": ""}, 5, {"line": "x"}]}) == (
        {"source": "", "observed_at_unix_ms": 0, "line": "x"},
    )
    many_logs = log_signals({"lines": [{"line": f"line-{index}"} for index in range(20)]})
    assert len(many_logs) == MAX_LOGS_PER_SERVICE

    assert host_entries({}) == ()
    assert host_entries({"hosts": [{"agents": []}]}) == ()
    hosts = host_entries(
        {
            "hosts": [
                {
                    "host_id": "h" * 500,
                    "environment": "e" * 500,
                    "agents": [{"agent_id": "a"}],
                }
            ]
        }
    )
    assert len(hosts[0]["host_id"]) == 128
    assert len(hosts[0]["environment"]) == 64
    assert hosts[0]["agents"] == 1


def test_service_mcp_configuration_is_validated_and_never_printed() -> None:
    document = {
        "command": "/opt/ops-mcp",
        "args": ["--endpoint", "http://127.0.0.1:7444"],
        "env": {"OPS_TOKEN_FILE": "/home/operator/ops-control/operator.token"},
    }
    settings = Settings(service_mcp_json=json.dumps(document))
    parameters = build_service_mcp(settings)
    assert parameters is not None
    assert parameters.command == "/opt/ops-mcp"
    assert parameters.args == ["--endpoint", "http://127.0.0.1:7444"]
    summary = settings.redacted_summary()
    assert summary["service_mcp_configured"] is True
    assert "operator.token" not in json.dumps(summary)

    assert build_service_mcp(Settings()) is None
    for bad in [
        "not json",
        "[]",
        json.dumps({"command": ""}),
        json.dumps({"command": "x", "args": "not-a-list"}),
        json.dumps({"command": "x", "env": {"A": 1}}),
        json.dumps({"command": "x", "cwd": 5}),
    ]:
        with pytest.raises(ValueError):
            build_service_mcp(Settings(service_mcp_json=bad))


@pytest.mark.mcp_transport
def test_the_investigation_endpoint_uses_live_service_evidence(tmp_path: Path) -> None:
    from fastapi.testclient import TestClient

    from ai_analyst.factory import create_app

    document = {
        "command": sys.executable,
        "args": ["-m", "tests.fixtures.service_mcp"],
        "env": {"PYTHONPATH": str(ROOT), "PATH": "/usr/bin:/bin"},
        "cwd": str(ROOT),
    }
    settings = Settings(
        auth_token="test-token-0123456789abcdef",
        auth_tenant="tenant-alpha",
        llm_provider="mock",
        llm_model="mock-grounded-v1",
        embedding_provider="hash",
        embedding_model="local-hash-v1",
        embedding_dimension=64,
        qdrant_collection="test_runbook_chunks",
        max_total_tokens=1024,
        max_context_tokens=800,
        max_output_tokens=64,
        prompt_overhead_tokens=80,
        retrieval_candidate_limit=10,
        retrieval_top_k=3,
        provider_max_concurrency=2,
        provider_queue_wait_seconds=1.0,
        request_timeout_seconds=10.0,
        chunk_max_chars=400,
        chunk_overlap_chars=50,
        service_mcp_json=json.dumps(document),
        service_mcp_timeout_seconds=8.0,
    )
    app = create_app(settings)
    headers = {"Authorization": "Bearer test-token-0123456789abcdef"}
    body = {
        "incident_id": "inc-live",
        "summary": "worker memory pressure",
        "evidence": [
            {"statement": "rss is rising", "source": "metrics", "confidence": "high"}
        ],
        "diagnostics": ["host.memory.inspect"],
        "proposed_operation": "service.restart",
        "risk_class": "R3",
        "approval": {"approver": "operator-1", "approved": True, "reason": "ok"},
    }
    with TestClient(app) as client:
        response = client.post("/v1/operations/investigate", headers=headers, json=body)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["service_evidence"] == "live"
    assert data["service_evidence_summary"] == {
        "source": "mcp:services.list+signals",
        "services": 2,
        "hosts": 1,
        "metrics": 1,
        "health": 2,
        "anomalies": 1,
        "logs": 1,
    }
    service_events = [
        event for event in data["trace"] if event.get("code") == "service_evidence"
    ]
    assert service_events and service_events[0]["data"]["count"] == 2
    assert service_events[0]["data"]["trusted"] is False
    assert service_events[0]["data"]["metrics"] == 1
    assert service_events[0]["data"]["health"] == 2
    assert service_events[0]["data"]["anomalies"] == 1
    assert service_events[0]["data"]["logs"] == 1
    host_events = [
        event for event in data["trace"] if event.get("code") == "host_evidence"
    ]
    assert host_events and host_events[0]["data"]["count"] == 1
