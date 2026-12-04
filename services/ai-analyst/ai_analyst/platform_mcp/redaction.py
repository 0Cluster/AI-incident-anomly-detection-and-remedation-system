"""Defense-in-depth redaction for tool observations and logs.

The patterns cover common fake credentials and contact identifiers used in the
tests. They are intentionally small and deterministic, not a data-loss
prevention system. They do not detect arbitrary PII, binary secrets, secrets
split across lines, or values that do not match the listed shapes.
"""

from __future__ import annotations

import re
from typing import Any

REDACTED = "[REDACTED]"
REDACTED_EMAIL = "[REDACTED_EMAIL]"
REDACTED_API_KEY = "[REDACTED_API_KEY]"
REDACTED_AUTHORIZATION = "Bearer [REDACTED]"

_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}"), REDACTED_AUTHORIZATION),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{8,}\b"), REDACTED_API_KEY),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), REDACTED_API_KEY),
    (
        re.compile(
            r"(?i)\b(api[_-]?key|access[_-]?key|secret|password|passwd|token)"
            r"\s*[:=]\s*[\"']?[^\s\"',;]{4,}"
        ),
        rf"\1={REDACTED}",
    ),
    (
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        REDACTED_EMAIL,
    ),
)

_SENSITIVE_KEYS = {
    "authorization",
    "api_key",
    "apikey",
    "access_key",
    "password",
    "passwd",
    "secret",
    "token",
    "bearer",
    "cookie",
    "set-cookie",
    "prompt",
    "messages",
    "content",
    "payload",
}
_SENSITIVE_SUFFIXES = ("_token", "_secret", "_key", "_password", "_authorization")


def is_sensitive_key(key: str) -> bool:
    lowered = key.lower().replace("-", "_").replace(".", "_").lstrip("_")
    return lowered in _SENSITIVE_KEYS or lowered.endswith(_SENSITIVE_SUFFIXES)


def redact_text(value: str) -> str:
    """Mask common secret/PII shapes in a string."""

    if not value:
        return value
    redacted = value
    for pattern, replacement in _PATTERNS:
        redacted = pattern.sub(replacement, redacted)
    return redacted


def redact_data(value: Any, *, key: str = "") -> Any:
    """Recursively redact sensitive keys and string values.

    Keys such as ``payload`` and ``content`` are replaced entirely because
    they can carry unrestricted upstream data. This is deliberate: diagnostic
    tools should return a narrow, explicitly selected shape rather than a
    serialized event or query result.
    """

    if is_sensitive_key(key):
        return REDACTED
    if isinstance(value, dict):
        return {
            str(item_key): redact_data(item, key=str(item_key)) for item_key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_data(item, key=key) for item in value]
    if isinstance(value, str):
        return redact_text(value)
    return value
