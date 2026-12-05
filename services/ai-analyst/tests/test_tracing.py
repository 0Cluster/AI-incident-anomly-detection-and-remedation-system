"""Tests for the local trace exporter."""

from __future__ import annotations

import json

from ai_analyst.tracing import (
    LocalExporter,
    Span,
    TraceContext,
    WorkflowTracer,
    redact_attributes,
)


def test_traceparent_round_trip_and_validation() -> None:
    root = TraceContext.new()
    parsed = TraceContext.parse(root.traceparent())
    assert parsed == root
    assert TraceContext.parse("00-not-a-traceparent") is None
    assert TraceContext.parse("00-" + "0" * 32 + "-" + "1" * 16 + "-01") is None
    assert TraceContext.parse(None) is None
    child = root.child()
    assert child.trace_id == root.trace_id
    assert child.span_id != root.span_id


def test_attributes_are_redacted_and_bounded() -> None:
    attributes = redact_attributes(
        {
            "job_id": "job-1",
            "api_key": "sk-secret",
            "nested": {"password": "hunter2", "ok": 1},
            "note": "x" * 5_000,
        }
    )
    assert attributes["job_id"] == "job-1"
    assert attributes["api_key"] == "[REDACTED]"
    assert attributes["nested"]["password"] == "[REDACTED]"
    assert attributes["nested"]["ok"] == 1
    assert attributes["note"].endswith("[truncated]")
    assert len(attributes["note"]) < 5_000


def test_exporter_is_bounded_and_links_spans() -> None:
    exporter = LocalExporter(capacity=3)
    tracer = WorkflowTracer(exporter, TraceContext.new())
    for index in range(5):
        tracer.state("BUILD_HYPOTHESES", f"step-{index}", {"index": index})
    assert len(exporter.spans) == 3
    assert exporter.dropped == 2
    spans = exporter.spans
    assert spans[1].parent_span_id == spans[0].context.span_id
    assert all(span.context.trace_id == tracer.root.trace_id for span in spans)


def test_export_is_redacted_jsonl_without_network() -> None:
    exporter = LocalExporter()
    tracer = WorkflowTracer(exporter)
    tracer.state(
        "REQUEST_REMOTE_INSPECTION",
        "request",
        {"operation": "host.memory.inspect", "authorization": "Bearer secret"},
    )
    exported = exporter.export_jsonl()
    assert "host.memory.inspect" in exported
    assert "Bearer secret" not in exported
    payload = json.loads(exported.splitlines()[0])
    assert payload["attributes"]["authorization"] == "[REDACTED]"
    assert payload["name"].startswith("workflow.request_remote_inspection")


def test_a_custom_sink_receives_the_span_batch() -> None:
    class CollectingSink:
        def __init__(self) -> None:
            self.batches: list[list[Span]] = []

        def export(self, spans: list[Span]) -> None:
            self.batches.append(spans)

    sink = CollectingSink()
    exporter = LocalExporter(sink=sink)
    tracer = WorkflowTracer(exporter)
    tracer.state("POLICY_EVALUATION", "decision", {"effect": "ALLOW"})
    exporter.export_jsonl()
    assert len(sink.batches) == 1
    assert sink.batches[0][0].attributes["effect"] == "ALLOW"
