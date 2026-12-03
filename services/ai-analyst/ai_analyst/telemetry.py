"""Redacted structured logging and small in-process metrics."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections import Counter
from datetime import UTC, datetime
from typing import Any

_SENSITIVE_EXACT = {
    "authorization",
    "api_key",
    "password",
    "secret",
    "token",
    "prompt",
    "content",
    "messages",
    "evidence",
}
_SENSITIVE_SUFFIXES = ("_token", "_secret", "_key", "_password", "_authorization")
_STANDARD_LOG_KEYS = {
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "message",
    "asctime",
    "taskName",
}


def tenant_hash(tenant_id: str) -> str:
    return hashlib.sha256(tenant_id.encode("utf-8")).hexdigest()[:12]


def _redact_value(key: str, value: Any) -> Any:
    lowered = key.lower()
    if lowered in _SENSITIVE_EXACT or lowered.endswith(_SENSITIVE_SUFFIXES):
        return "[REDACTED]"
    if isinstance(value, dict):
        return {str(k): _redact_value(str(k), v) for k, v in value.items()}
    if isinstance(value, list):
        return [_redact_value(key, item) for item in value]
    return value


class JsonFormatter(logging.Formatter):
    """Small JSON formatter that drops accidental secret-bearing fields."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key in _STANDARD_LOG_KEYS or key.startswith("_"):
                continue
            payload[key] = _redact_value(key, value)
        if record.exc_info:
            payload["error_type"] = (
                record.exc_info[0].__name__ if record.exc_info[0] else "Exception"
            )
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), default=str)


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
    # Uvicorn's access logger is useful but its default formatter is plain text.
    # The application's own events use the JSON handler above.
    logging.getLogger("ai_analyst").setLevel(level)


class Metrics:
    """Bounded, process-local counters for the demo.

    These are not a multi-process metrics system. They are useful for local
    verification and are exposed as Prometheus text at ``/metrics``.
    """

    def __init__(self) -> None:
        self._requests: Counter[str] = Counter()
        self._retrieval: Counter[str] = Counter()
        self._provider_errors: Counter[str] = Counter()
        self._cancellations = 0
        self._usage: Counter[str] = Counter()
        self._input_tokens: Counter[str] = Counter()
        self._output_tokens: Counter[str] = Counter()
        self._ttft_count = 0
        self._ttft_sum = 0.0
        self._duration_count = 0
        self._duration_sum = 0.0

    def request(self, outcome: str) -> None:
        self._requests[outcome] += 1

    def retrieval(self, mode: str, branch_status: dict[str, str]) -> None:
        self._retrieval[f"mode={mode}"] += 1
        for branch, status in branch_status.items():
            self._retrieval[f"branch={branch},status={status}"] += 1

    def provider_error(self, category: str) -> None:
        self._provider_errors[category] += 1

    def cancellation(self) -> None:
        self._cancellations += 1

    def usage(self, status: str, input_tokens: int | None, output_tokens: int | None) -> None:
        self._usage[status] += 1
        if input_tokens is not None:
            self._input_tokens[status] += input_tokens
        if output_tokens is not None:
            self._output_tokens[status] += output_tokens

    def ttft(self, seconds: float) -> None:
        self._ttft_count += 1
        self._ttft_sum += max(0.0, seconds)

    def duration(self, seconds: float) -> None:
        self._duration_count += 1
        self._duration_sum += max(0.0, seconds)

    def render_prometheus(self) -> str:
        lines: list[str] = []

        def counter(name: str, labels: str, value: int | float) -> None:
            lines.append(f"{name}{{{labels}}} {value}")

        for outcome, count in sorted(self._requests.items()):
            counter("ai_analyst_requests_total", f'outcome="{outcome}"', count)
        for key, count in sorted(self._retrieval.items()):
            counter("ai_analyst_retrieval_total", key, count)
        for category, count in sorted(self._provider_errors.items()):
            counter("ai_analyst_provider_errors_total", f'category="{category}"', count)
        counter("ai_analyst_cancellations_total", "", self._cancellations)
        for status, count in sorted(self._usage.items()):
            counter("ai_analyst_usage_total", f'status="{status}"', count)
        for status, count in sorted(self._input_tokens.items()):
            counter("ai_analyst_input_tokens_total", f'status="{status}"', count)
        for status, count in sorted(self._output_tokens.items()):
            counter("ai_analyst_output_tokens_total", f'status="{status}"', count)
        lines.append(f"ai_analyst_ttft_seconds_count {self._ttft_count}")
        lines.append(f"ai_analyst_ttft_seconds_sum {self._ttft_sum:.6f}")
        lines.append(f"ai_analyst_stream_duration_seconds_count {self._duration_count}")
        lines.append(f"ai_analyst_stream_duration_seconds_sum {self._duration_sum:.6f}")
        return "\n".join(lines) + "\n"


def elapsed_ms(started_at: float) -> int:
    return max(0, int((time.perf_counter() - started_at) * 1000))
