"""Optional network trace exporters: OTLP/HTTP and Langfuse.

Both exporters are opt-in, bounded, redacted, and failure-isolated. A failed
export never fails an investigation; it sets ``last_error`` and increments a
drop counter. The default deployment uses :class:`ai_analyst.tracing.LocalExporter`
with no network egress.

These are protocol adapters, not a claim that a collector or Langfuse instance
is deployed. Tests use ``httpx.MockTransport`` and never reach the network.
"""

from __future__ import annotations

import base64
import contextlib
import json
import logging
import secrets
import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Protocol

import httpx

from ai_analyst.config import Settings
from ai_analyst.tracing import Span, redact_attributes

logger = logging.getLogger(__name__)

MAX_BATCH = 256
MAX_RETRIES = 2
DEFAULT_TIMEOUT_SECONDS = 2.0
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


class HttpClient(Protocol):
    def post(
        self, url: str, *, json: Any, headers: Mapping[str, str], timeout: float
    ) -> httpx.Response: ...


class _BaseExporter:
    """Shared bounded-batch, retry, and failure-isolation behavior."""

    def __init__(
        self,
        *,
        client: HttpClient | None = None,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = MAX_RETRIES,
        retry_delay_seconds: float = 0.05,
        max_batch: int = MAX_BATCH,
    ) -> None:
        self._client = client
        self.timeout_seconds = max(0.1, min(timeout_seconds, 30.0))
        self.max_retries = max(0, min(max_retries, 5))
        self.retry_delay_seconds = max(0.0, min(retry_delay_seconds, 5.0))
        self.max_batch = max(1, min(max_batch, 1_024))
        self.exported = 0
        self.dropped = 0
        self.last_error: str | None = None

    def _client_or_default(self) -> HttpClient:
        if self._client is None:
            self._client = httpx.Client()
        return self._client

    def _post(self, url: str, payload: Any, headers: Mapping[str, str]) -> bool:
        client = self._client_or_default()
        for attempt in range(self.max_retries + 1):
            try:
                response = client.post(
                    url, json=payload, headers=headers, timeout=self.timeout_seconds
                )
            except Exception as exc:  # network failure is isolated
                self.last_error = f"{type(exc).__name__}: {exc}"[:200]
                if attempt >= self.max_retries:
                    return False
                self._backoff(attempt)
                continue
            if response.status_code < 300:
                self.last_error = None
                return True
            self.last_error = f"http_{response.status_code}"
            if response.status_code not in _RETRYABLE_STATUS or attempt >= self.max_retries:
                return False
            self._backoff(attempt)
        return False

    def _backoff(self, attempt: int) -> None:
        if self.retry_delay_seconds:
            time.sleep(self.retry_delay_seconds * (2**attempt))

    def close(self) -> None:
        client = self._client
        if client is not None and hasattr(client, "close"):
            client.close()  # type: ignore[attr-defined]


def _bounded_spans(spans: Sequence[Span], max_batch: int) -> list[Span]:
    return list(spans[:max_batch])


def _ns(timestamp: str) -> int:
    try:
        parsed = datetime.fromisoformat(timestamp)
    except ValueError:
        return int(time.time() * 1_000_000_000)
    return int(parsed.timestamp() * 1_000_000_000)


def _otlp_value(value: Any) -> dict[str, Any]:
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}
    if isinstance(value, float):
        return {"doubleValue": value}
    return {"stringValue": str(value)[:2_100]}


class OtlpHttpExporter(_BaseExporter):
    """Minimal OTLP/HTTP JSON exporter for the `traces` signal."""

    def __init__(
        self,
        endpoint: str,
        *,
        service_name: str = "ai-analyst",
        headers: Mapping[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        base = endpoint.rstrip("/")
        self.url = base if base.endswith("/v1/traces") else f"{base}/v1/traces"
        self.service_name = service_name[:128]
        self.headers = {"content-type": "application/json", **(headers or {})}

    def export(self, spans: list[Span]) -> None:
        batch = _bounded_spans(spans, self.max_batch)
        if not batch:
            return
        resource = {
            "attributes": [
                {"key": "service.name", "value": {"stringValue": self.service_name}},
                {"key": "telemetry.sdk.language", "value": {"stringValue": "python"}},
            ]
        }
        otlp_spans = [self._span(span) for span in batch]
        payload = {"resourceSpans": [{"resource": resource, "scopeSpans": [{"spans": otlp_spans}]}]}
        if self._post(self.url, payload, self.headers):
            self.exported += len(batch)
        else:
            self.dropped += len(batch)

    @staticmethod
    def _span(span: Span) -> dict[str, Any]:
        attributes = redact_attributes(span.attributes)
        end_ns = _ns(span.started_at) + span.duration_ms * 1_000_000
        result: dict[str, Any] = {
            "traceId": span.context.trace_id,
            "spanId": span.context.span_id,
            "name": span.name[:512],
            "kind": 1,
            "startTimeUnixNano": str(_ns(span.started_at)),
            "endTimeUnixNano": str(end_ns),
            "attributes": [
                {"key": key[:128], "value": _otlp_value(value)}
                for key, value in attributes.items()
            ],
            "status": {"code": 1 if span.status == "ok" else 2},
        }
        if span.parent_span_id:
            result["parentSpanId"] = span.parent_span_id
        return result


def _base64_id(trace_or_span_id: str, width: int) -> str:
    try:
        return base64.b64encode(bytes.fromhex(trace_or_span_id)).decode("ascii")[:width]
    except (ValueError, TypeError):
        return base64.b64encode(secrets.token_bytes(width // 2)).decode("ascii")[:width]


class LangfuseExporter(_BaseExporter):
    """Batch-ingestion adapter for the Langfuse `/api/public/ingestion` API."""

    def __init__(
        self,
        host: str,
        public_key: str,
        secret_key: str,
        *,
        client: HttpClient | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(client=client, **kwargs)
        self.url = host.rstrip("/") + "/api/public/ingestion"
        credential = base64.b64encode(f"{public_key}:{secret_key}".encode()).decode("ascii")
        self.headers = {
            "content-type": "application/json",
            "authorization": f"Basic {credential}",
        }

    def export(self, spans: list[Span]) -> None:
        batch = _bounded_spans(spans, self.min_batch())
        if not batch:
            return
        events: list[dict[str, Any]] = []
        seen_traces: set[str] = set()
        for span in batch:
            trace_id = _base64_id(span.context.trace_id, 32)
            if span.context.trace_id not in seen_traces:
                seen_traces.add(span.context.trace_id)
                events.append(
                    {
                        "id": secrets.token_hex(16),
                        "type": "trace-create",
                        "timestamp": span.started_at,
                        "body": {
                            "id": trace_id,
                            "name": "ai-analyst-investigation",
                            "timestamp": span.started_at,
                            "metadata": {"source": "ai-analyst"},
                        },
                    }
                )
                if len(events) >= self.max_batch:
                    break
            attributes = redact_attributes(span.attributes)
            events.append(
                {
                    "id": secrets.token_hex(16),
                    "type": "span-create",
                    "timestamp": span.started_at,
                    "body": {
                        "id": _base64_id(span.context.span_id, 16),
                        "traceId": trace_id,
                        "name": span.name[:512],
                        "startTime": span.started_at,
                        "endTime": span.started_at,
                        "metadata": attributes,
                    },
                }
            )
            if len(events) >= self.max_batch:
                break
        if self._post(self.url, {"batch": events}, self.headers):
            self.exported += len(batch)
        else:
            self.dropped += len(batch)

    def min_batch(self) -> int:
        return max(1, self.max_batch // 2)


class CompositeExporter:
    """Fan out to several exporters, isolating one failure from the others."""

    def __init__(self, exporters: Sequence[Any]) -> None:
        self.exporters = list(exporters)

    def export(self, spans: list[Span]) -> None:
        for exporter in self.exporters:
            try:
                exporter.export(spans)
            except Exception as exc:  # never fail an investigation on telemetry
                logger.warning("trace exporter failed: %s", type(exc).__name__)

    def close(self) -> None:
        for exporter in self.exporters:
            with contextlib.suppress(Exception):
                exporter.close()


def build_exporters(settings: Settings) -> list[Any]:
    """Build enabled exporters from redacted settings; empty by default."""

    exporters: list[Any] = []
    if settings.otlp_endpoint:
        headers: dict[str, str] = {}
        if settings.otlp_headers:
            try:
                parsed = json.loads(settings.otlp_headers.get_secret_value())
                if isinstance(parsed, dict):
                    headers = {str(key)[:128]: str(value)[:512] for key, value in parsed.items()}
            except (json.JSONDecodeError, TypeError):
                logger.warning("OTLP headers are not valid JSON; sending without extra headers")
        exporters.append(
            OtlpHttpExporter(
                settings.otlp_endpoint,
                service_name=settings.otlp_service_name,
                headers=headers,
                timeout_seconds=settings.telemetry_timeout_seconds,
                max_retries=settings.telemetry_max_retries,
                max_batch=settings.telemetry_max_batch,
            )
        )
    if settings.langfuse_enabled:
        if not (settings.langfuse_host and settings.langfuse_public_key
                and settings.langfuse_secret_key):
            logger.warning("Langfuse is enabled but host/keys are incomplete; skipping")
        else:
            exporters.append(
                LangfuseExporter(
                    settings.langfuse_host,
                    settings.langfuse_public_key.get_secret_value(),
                    settings.langfuse_secret_key.get_secret_value(),
                    timeout_seconds=settings.telemetry_timeout_seconds,
                    max_retries=settings.telemetry_max_retries,
                    max_batch=settings.telemetry_max_batch // 2,
                )
            )
    return exporters
