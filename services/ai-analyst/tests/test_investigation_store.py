"""Durable investigation state tests."""

from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from ai_analyst.config import Settings
from ai_analyst.factory import create_app
from ai_analyst.investigation_store import (
    FileInvestigationStore,
    InMemoryInvestigationStore,
    compute_hash,
    request_fingerprint,
)


def request_body(incident: str = "inc-store-1", summary: str = "disk growing") -> Any:
    return SimpleNamespace(
        incident_id=incident,
        summary=summary,
        evidence=[
            SimpleNamespace(
                model_dump=lambda mode: {
                    "statement": "disk 90%",
                    "source": "metrics",
                    "confidence": "high",
                }
            )
        ],
        diagnostics=(),
        proposed_operation=None,
        playbook_version=1,
        risk_class="R3",
        verify=True,
        services=(),
    )


def settings(tmp_path: Any, store_path: str | None) -> Settings:
    return Settings(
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
        investigation_store_path=store_path,
        investigation_max_records=4,
    )


BODY = {
    "incident_id": "inc-store-1",
    "summary": "disk growing",
    "evidence": [{"statement": "disk 90%", "source": "metrics", "confidence": "high"}],
    "diagnostics": [],
    "verify": True,
}


def test_memory_store_is_idempotent_tenant_scoped_and_bounded() -> None:
    store = InMemoryInvestigationStore(max_records=2)
    fingerprint = request_fingerprint("tenant-a", request_body())
    first = store.put("tenant-a", "inc-store-1", fingerprint, {"status": "ok"})
    assert store.get("tenant-a", "inc-store-1", fingerprint) == first
    assert store.get("tenant-b", "inc-store-1", fingerprint) is None
    assert store.get_by_incident("tenant-a", "inc-store-1") == first
    assert store.list("tenant-a", 10, 0) == [first]
    assert store.list("tenant-b", 10, 0) == []
    store.put("tenant-b", "inc-store-1", "b" * 64, {"status": "other"})
    assert store.count() == 2
    store.put("tenant-c", "inc-store-2", "c" * 64, {"status": "third"})
    assert store.count() == 2
    assert store.get("tenant-a", "inc-store-1", fingerprint) is None  # oldest evicted


def test_file_store_replays_and_detects_tampering(tmp_path: Any) -> None:
    path = tmp_path / "investigations.jsonl"
    store = FileInvestigationStore(path, max_records=4)
    fingerprint = request_fingerprint("tenant-a", request_body())
    stored = store.put("tenant-a", "inc-store-1", fingerprint, {"status": "ok"})
    assert stored["sequence"] == 0
    reopened = FileInvestigationStore(path, max_records=4)
    assert reopened.get("tenant-a", "inc-store-1", fingerprint) == stored
    assert reopened.count() == 1
    assert oct(path.stat().st_mode & 0o777) == "0o600"

    # Replaying the same request does not append a record.
    reopened.put("tenant-a", "inc-store-1", fingerprint, {"status": "different"})
    assert FileInvestigationStore(path, max_records=4).count() == 1

    raw = path.read_text().splitlines()
    entry = json.loads(raw[0])
    entry["result"]["status"] = "tampered"
    path.write_text(json.dumps(entry) + "\n")
    with pytest.raises(ValueError, match="investigation_hash_invalid"):
        FileInvestigationStore(path, max_records=4)

    path.write_text(json.dumps(json.loads(raw[0]))[:-1])  # torn tail
    assert FileInvestigationStore(path, max_records=4).count() == 0


def test_hash_covers_only_chained_fields() -> None:
    entry = {
        "schema_version": 1,
        "sequence": 0,
        "tenant_id": "t",
        "incident_id": "i",
        "fingerprint": "f" * 64,
        "recorded_at": "2026-01-01T00:00:00.000+00:00",
        "result": {"status": "ok"},
        "prev_hash": "0" * 64,
    }
    base = compute_hash(entry)
    assert compute_hash({**entry, "hash": base}) == base
    assert compute_hash({**entry, "result": {"status": "bad"}}) != base


@pytest.mark.mcp_transport
def test_endpoint_persists_and_replays_investigations(tmp_path: Any) -> None:
    path = str(tmp_path / "investigations.jsonl")
    app = create_app(settings(tmp_path, path))
    headers = {"Authorization": "Bearer test-token-0123456789abcdef"}
    with TestClient(app) as client:
        first = client.post("/v1/operations/investigate", headers=headers, json=BODY)
        assert first.status_code == 200, first.text
        assert first.json().get("replayed") is not True

        replay = client.post("/v1/operations/investigate", headers=headers, json=BODY)
        assert replay.status_code == 200, replay.text
        assert replay.json()["replayed"] is True
        assert replay.json()["incident_id"] == first.json()["incident_id"]

        changed = client.post(
            "/v1/operations/investigate",
            headers=headers,
            json={**BODY, "summary": "different summary"},
        )
        assert changed.status_code == 200
        assert changed.json().get("replayed") is not True

        listing = client.get("/v1/operations/investigations", headers=headers)
        assert listing.status_code == 200
        assert listing.json()["limit"] == 20
        records = listing.json()["investigations"]
        assert len(records) == 2
        assert all(record["tenant_id"] == "tenant-alpha" for record in records)

        detail = client.get(
            "/v1/operations/investigations/inc-store-1", headers=headers
        )
        assert detail.status_code == 200
        assert detail.json()["incident_id"] == "inc-store-1"

        missing = client.get(
            "/v1/operations/investigations/inc-missing", headers=headers
        )
        assert missing.status_code == 404

    assert FileInvestigationStore(path, max_records=4).count() == 2
