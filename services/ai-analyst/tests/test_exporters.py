"""Offline tests for the optional OTLP/Langfuse trace exporters.

All HTTP is served by ``httpx.MockTransport``; no test reaches the network.
"""

from __future__ import annotations

import base64
import json
from typing import Any

import httpx
import pytest

from ai_analyst.config import Settings
from ai_analyst.exporters import (
    CompositeExporter,
    LangfuseExporter,
    OtlpHttpExporter,
    build_exporters,
)
from ai_analyst.tracing import Span, TraceContext


def span(name: str = "workflow.diagnose.observed", **attributes: Any) -> Span:
    return Span(
        name=name,
        context=TraceContext.new(),
        parent_span_id=None,
        started_at="2026-12-06T10:00:00.000+00:00",
        duration_ms=3,
        status="ok",
        attributes=dict(attributes),
    )


def client(handler: Any) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_otlp_exporter_sends_bounded_redacted_json() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json={})

    exporter = OtlpHttpExporter(
        "http://collector.local:4318",
        service_name="ai-analyst",
        client=client(handler),
        max_retries=0,
        retry_delay_seconds=0,
    )
    exporter.export(
        [
            span(
                api_key="super-secret",
                authorization="Bearer leaked",
                detail="x" * 5_000,
            )
        ]
    )

    assert exporter.exported == 1
    assert exporter.dropped == 0
    assert len(calls) == 1
    assert str(calls[0].url) == "http://collector.local:4318/v1/traces"
    payload = json.loads(calls[0].content)
    otlp_span = payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
    attributes = {item["key"]: item["value"] for item in otlp_span["attributes"]}
    assert attributes["api_key"]["stringValue"] == "[REDACTED]"
    assert attributes["authorization"]["stringValue"] == "[REDACTED]"
    assert attributes["detail"]["stringValue"].endswith("...[truncated]")
    assert otlp_span["traceId"] and otlp_span["spanId"]


def test_otlp_exporter_retries_retryable_status_then_succeeds() -> None:
    statuses = iter([429, 200])
    attempts: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        attempts.append(1)
        return httpx.Response(next(statuses), json={})

    exporter = OtlpHttpExporter(
        "http://collector.local:4318",
        client=client(handler),
        max_retries=2,
        retry_delay_seconds=0,
    )
    exporter.export([span()])

    assert len(attempts) == 2
    assert exporter.exported == 1
    assert exporter.last_error is None


def test_exporter_failure_is_isolated_and_counted() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    exporter = OtlpHttpExporter(
        "http://collector.local:4318",
        client=client(handler),
        max_retries=1,
        retry_delay_seconds=0,
    )
    exporter.export([span(), span()])

    assert exporter.exported == 0
    assert exporter.dropped == 2
    assert exporter.last_error == "http_503"


def test_network_exception_is_isolated() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    exporter = OtlpHttpExporter(
        "http://collector.local:4318",
        client=client(handler),
        max_retries=0,
        retry_delay_seconds=0,
    )
    exporter.export([span()])

    assert exporter.dropped == 1
    assert exporter.last_error is not None
    assert "super-secret" not in (exporter.last_error or "")


def test_langfuse_exporter_uses_basic_auth_and_batched_ingestion() -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(207, json={})

    exporter = LangfuseExporter(
        "http://langfuse.local",
        "public-key",
        "secret-key",
        client=client(handler),
        max_retries=0,
        retry_delay_seconds=0,
    )
    exporter.export([span(), span()])

    assert exporter.exported == 2
    expected = base64.b64encode(b"public-key:secret-key").decode("ascii")
    assert calls[0].headers["authorization"] == f"Basic {expected}"
    payload = json.loads(calls[0].content)
    types = {event["type"] for event in payload["batch"]}
    assert types == {"trace-create", "span-create"}
    assert len(payload["batch"]) >= 3  # one trace plus one span per trace
    for event in payload["batch"]:
        assert set(event["body"]).isdisjoint({"api_key", "authorization"})


def test_composite_exporter_keeps_one_failure_from_hiding_another() -> None:
    class Broken:
        def export(self, spans: list[Span]) -> None:
            raise RuntimeError("boom")

        def close(self) -> None:
            raise RuntimeError("boom")

    received: list[Span] = []

    class Recording:
        def export(self, spans: list[Span]) -> None:
            received.extend(spans)

        def close(self) -> None:
            pass

    composite = CompositeExporter([Broken(), Recording()])
    composite.export([span()])
    composite.close()

    assert len(received) == 1


def test_build_exporters_is_empty_by_default_and_validates_settings() -> None:
    assert build_exporters(Settings()) == []

    settings = Settings(
        otlp_endpoint="http://collector.local:4318",
        otlp_headers='{"x-scope": "team-a"}',
        langfuse_enabled=True,
        langfuse_host="http://langfuse.local",
        langfuse_public_key="pk",
        langfuse_secret_key="sk",
    )
    exporters = build_exporters(settings)
    assert [type(item) for item in exporters] == [OtlpHttpExporter, LangfuseExporter]

    with pytest.raises(ValueError):
        Settings(langfuse_enabled=True, langfuse_host="http://langfuse.local")

    with pytest.raises(ValueError):
        Settings(otlp_headers="not-json")

    summary = settings.redacted_summary()
    assert summary["otlp_endpoint"] == "http://collector.local:4318"
    assert summary["langfuse_keys_configured"] is True
    assert "secret-key" not in json.dumps(summary)
    assert "pk" not in json.dumps(summary)
