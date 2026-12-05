"""Local, bounded trace export for investigation workflows.

This is an OpenTelemetry/Langfuse-shaped *local* exporter, not an integration
with either service. It produces W3C trace context, redacted span records, and
JSON Lines that a future collector could ship. No network egress is performed.
"""

from __future__ import annotations

import json
import re
import secrets
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

_TRACEPARENT = re.compile(r"^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")
_SENSITIVE = {
    "authorization",
    "api_key",
    "password",
    "secret",
    "token",
    "prompt",
    "content",
    "evidence",
    "private_key",
}
_SENSITIVE_SUFFIXES = ("_token", "_secret", "_key", "_password", "_authorization")
MAX_ATTRIBUTE_CHARS = 2_000
MAX_SPANS = 5_000


@dataclass(frozen=True, slots=True)
class TraceContext:
    trace_id: str
    span_id: str
    flags: str = "01"

    @classmethod
    def new(cls) -> TraceContext:
        return cls(secrets.token_hex(16), secrets.token_hex(8))

    @classmethod
    def parse(cls, traceparent: str | None) -> TraceContext | None:
        if not traceparent:
            return None
        match = _TRACEPARENT.match(traceparent.strip().lower())
        if not match:
            return None
        trace_id, span_id, flags = match.groups()
        if trace_id == "0" * 32 or span_id == "0" * 16:
            return None
        return cls(trace_id, span_id, flags)

    def child(self) -> TraceContext:
        return TraceContext(self.trace_id, secrets.token_hex(8), self.flags)

    def traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{self.flags}"


def redact_attributes(attributes: Mapping[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in attributes.items():
        lowered = key.lower()
        if lowered in _SENSITIVE or lowered.endswith(_SENSITIVE_SUFFIXES):
            result[key] = "[REDACTED]"
        elif isinstance(value, Mapping):
            result[key] = redact_attributes(value)
        elif isinstance(value, (list, tuple)):
            result[key] = [
                redact_attributes(item) if isinstance(item, Mapping) else _bounded(item)
                for item in value
            ]
        else:
            result[key] = _bounded(value)
    return result


def _bounded(value: Any) -> Any:
    if isinstance(value, str) and len(value) > MAX_ATTRIBUTE_CHARS:
        return value[:MAX_ATTRIBUTE_CHARS] + "...[truncated]"
    return value


@dataclass(frozen=True, slots=True)
class Span:
    name: str
    context: TraceContext
    parent_span_id: str | None
    started_at: str
    duration_ms: int
    status: str
    attributes: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "trace_id": self.context.trace_id,
            "span_id": self.context.span_id,
            "parent_span_id": self.parent_span_id,
            "started_at": self.started_at,
            "duration_ms": self.duration_ms,
            "status": self.status,
            "attributes": self.attributes,
        }


class TraceSink(Protocol):
    def record(self, span: Span) -> None: ...


class Exporter(Protocol):
    def export(self, spans: list[Span]) -> None: ...


@dataclass
class LocalExporter:
    """Bounded in-memory exporter with JSON Lines output and a pluggable sink."""

    capacity: int = 1_000
    sink: Exporter | None = None
    _spans: deque[Span] = field(default_factory=deque, init=False)
    _dropped: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        self.capacity = max(1, min(self.capacity, MAX_SPANS))
        self._spans = deque(maxlen=self.capacity)

    def record(self, span: Span) -> None:
        if len(self._spans) == self.capacity:
            self._dropped += 1
        self._spans.append(span)

    @property
    def spans(self) -> list[Span]:
        return list(self._spans)

    @property
    def dropped(self) -> int:
        return self._dropped

    def export_jsonl(self) -> str:
        spans = self.spans
        if self.sink is not None:
            self.sink.export(spans)
        return "\n".join(
            json.dumps(span.as_dict(), separators=(",", ":"), sort_keys=True) for span in spans
        )


class WorkflowTracer:
    """Create one span per workflow state change."""

    def __init__(self, exporter: LocalExporter, root: TraceContext | None = None) -> None:
        self.exporter = exporter
        self.root = root or TraceContext.new()
        self._last_span: str | None = None

    def state(self, state: str, code: str, attributes: Mapping[str, Any] | None = None) -> Span:
        context = self.root.child()
        span = Span(
            name=f"workflow.{state.lower()}.{code}",
            context=context,
            parent_span_id=self._last_span or self.root.span_id,
            started_at=datetime.now(UTC).isoformat(timespec="milliseconds"),
            duration_ms=0,
            status="ok",
            attributes=redact_attributes({"state": state, "code": code, **(attributes or {})}),
        )
        self._last_span = context.span_id
        self.exporter.record(span)
        return span
