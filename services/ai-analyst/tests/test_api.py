from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from ai_analyst.errors import ProviderError
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import StreamDone, TokenDelta, UsageReported
from tests.conftest import FakeProvider, FakeRetriever, FakeStream, outcome, parse_sse, source


def body(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "incident_id": "inc-2026-001",
        "title": "Payment authorization failures",
        "summary": "Checkout requests are failing with payment authorization errors.",
        "severity": "high",
        "service": "checkout",
        "event_type": "payment_authorization_failed",
        "signals": ["provider_timeout", "checkout_error_rate"],
    }
    payload.update(overrides)
    return payload


def test_stream_event_order_and_grounded_metadata(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, provider, _ = app_bundle
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    events = parse_sse(response.text)
    assert [name for name, _ in events] == ["meta", "token", "token", "usage", "done"]
    meta = events[0][1]
    assert meta["request_id"] == response.headers["x-request-id"]
    usage = next(data for name, data in events if name == "usage")
    assert usage["request_id"] == response.headers["x-request-id"]
    assert events[-1][1]["request_id"] == response.headers["x-request-id"]
    assert meta["sources"][0]["source_id"] == "S1"
    assert meta["allowed_citations"] == ["S1"]
    assert meta["retrieval_mode"] == "hybrid"
    assert events[-1][1]["citations"] == ["S1"]
    assert events[-1][1]["finish_reason"] == "stop"
    assert retriever.calls == [("tenant-alpha", retriever.calls[0][1])]
    assert provider.calls


def test_missing_or_invalid_auth_is_rejected(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
) -> None:
    client, retriever, provider, _ = app_bundle
    missing = client.post("/v1/incidents/analyze", json=body())
    assert missing.status_code == 401
    invalid = client.post(
        "/v1/incidents/analyze",
        headers={"Authorization": "Bearer wrong-token"},
        json=body(),
    )
    assert invalid.status_code == 401
    assert retriever.calls == []
    assert provider.calls == []


def test_request_tenant_override_is_rejected(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, provider, _ = app_bundle
    response = client.post(
        "/v1/incidents/analyze",
        headers=auth_headers,
        json=body(tenant_id="tenant-beta"),
    )
    assert response.status_code == 422
    assert retriever.calls == []
    assert provider.calls == []


def test_authenticated_tenant_is_used_for_retrieval(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, _, _ = app_bundle
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    assert response.status_code == 200
    assert retriever.calls[0][0] == "tenant-alpha"


def test_request_body_size_is_bounded(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, provider, _ = app_bundle
    response = client.post(
        "/v1/incidents/analyze",
        headers=auth_headers,
        json=body(summary="x" * 70_000),
    )
    assert response.status_code == 413
    assert response.json()["detail"]["code"] == "request_too_large"
    assert "x-request-id" in response.headers
    assert retriever.calls == []
    assert provider.calls == []


def test_output_token_limit_is_enforced(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, provider, _ = app_bundle
    response = client.post(
        "/v1/incidents/analyze",
        headers=auth_headers,
        json=body(max_output_tokens=65),
    )
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "output_token_limit"
    assert retriever.calls == []
    assert provider.calls == []


def test_insufficient_evidence_is_grounded_and_does_not_call_provider(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, provider, _ = app_bundle
    retriever.result = outcome([])
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    assert response.status_code == 200
    events = parse_sse(response.text)
    assert [name for name, _ in events] == ["meta", "token", "usage", "done"]
    assert "Insufficient evidence" in events[1][1]["text"]
    assert events[0][1]["sources"] == []
    assert events[-1][1]["finish_reason"] == "insufficient_evidence"
    assert events[-1][1]["citations"] == []
    assert provider.calls == []


def test_provider_error_before_stream_returns_safe_json(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, _, provider, _ = app_bundle
    provider.start_error = ProviderError("provider_auth")
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    assert response.status_code == 502
    assert response.json()["detail"]["code"] == "provider_error"
    assert "request_id" in response.json()["detail"]


def test_provider_error_after_headers_emits_usage_and_safe_error(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, _, provider, _ = app_bundle
    stream = FakeStream([TokenDelta("partial")], error_after=1)
    provider.stream = stream
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    assert response.status_code == 200
    events = parse_sse(response.text)
    assert [name for name, _ in events] == ["meta", "token", "usage", "error"]
    assert events[-1][1]["code"] == "provider_error"
    assert events[-1][1]["request_id"] == response.headers["x-request-id"]
    assert events[-1][1]["partial_output"] is True
    assert stream.closed is True


def test_done_citations_only_include_sources_actually_cited(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, provider, _ = app_bundle
    retriever.result = outcome(
        [
            source(source_id="S1", runbook_id="rb-a"),
            source(source_id="S2", runbook_id="rb-b", chunk_id="chunk-2"),
        ]
    )
    provider.stream = FakeStream([TokenDelta("Only S1 is cited [S1]."), StreamDone("stop")])
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    events = parse_sse(response.text)
    assert events[-1][1]["citations"] == ["S1"]
    assert events[0][1]["allowed_citations"] == ["S1", "S2"]


def test_provider_usage_is_reported_as_actual(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, _, provider, _ = app_bundle
    provider.stream = FakeStream(
        [
            TokenDelta("Answer [S1]."),
            UsageReported(ProviderUsage(input_tokens=100, output_tokens=10, total_tokens=110)),
            StreamDone("stop"),
        ]
    )
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    events = parse_sse(response.text)
    usage = next(data for name, data in events if name == "usage")
    assert usage["status"] == "actual"
    assert usage["input_tokens"] == 100
    assert usage["output_tokens"] == 10
    assert usage["total_tokens"] == 110


def test_degraded_retrieval_is_visible_in_meta(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
) -> None:
    client, retriever, _, _ = app_bundle
    retriever.result = outcome(
        [source()],
        mode="dense_only",
        degraded=True,
        branch_status={"dense": "ok", "bm25": "unavailable"},
    )
    response = client.post("/v1/incidents/analyze", headers=auth_headers, json=body())
    events = parse_sse(response.text)
    meta = events[0][1]
    assert meta["retrieval_mode"] == "dense_only"
    assert meta["degraded"] is True
    assert meta["branch_status"]["bm25"] == "unavailable"


def test_health_readiness_and_metrics(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
) -> None:
    client, retriever, _, _ = app_bundle
    assert client.get("/healthz").json()["status"] == "ok"
    assert client.get("/readyz").status_code == 200
    retriever.ready_result = False
    not_ready = client.get("/readyz")
    assert not_ready.status_code == 503
    assert not_ready.json()["detail"]["code"] == "not_ready"
    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "ai_analyst_ttft_seconds_count" in metrics.text


@pytest.mark.parametrize("bad_value", [-1, 0, 2049])
def test_invalid_output_token_bounds_are_rejected(
    app_bundle: tuple[TestClient, FakeRetriever, FakeProvider, Any],
    auth_headers: dict[str, str],
    bad_value: int,
) -> None:
    client, retriever, provider, _ = app_bundle
    response = client.post(
        "/v1/incidents/analyze",
        headers=auth_headers,
        json=body(max_output_tokens=bad_value),
    )
    assert response.status_code == 422
    assert retriever.calls == []
    assert provider.calls == []
