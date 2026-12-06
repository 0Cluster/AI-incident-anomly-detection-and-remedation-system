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
    SnapshotServiceEvidence,
    build_service_mcp,
    fetch_service_evidence,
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
    assert snapshot.source == "mcp:services.list"
    entries = {entry["service_id"]: entry for entry in snapshot.entries}
    assert entries["unit:worker"]["state"] == "running"
    assert entries["unit:worker"]["instances"] == 2
    assert entries["unit:worker"]["rss_kib"] == 4096
    assert entries["unit:broken"]["state"] == "down"
    assert snapshot.services("host-1") == snapshot.entries
    assert snapshot.services("other-host") == ()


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
    service_events = [
        event for event in data["trace"] if event.get("code") == "service_evidence"
    ]
    assert service_events and service_events[0]["data"]["count"] == 2
    assert service_events[0]["data"]["trusted"] is False
