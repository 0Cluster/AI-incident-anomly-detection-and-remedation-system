"""Stable application-owned Server-Sent Events framing."""

from __future__ import annotations

import json
import re
from typing import Any

_EVENT_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")

SSE_HEADERS = {
    "Cache-Control": "no-cache, no-transform",
    "X-Accel-Buffering": "no",
    "Connection": "keep-alive",
}


def format_sse(event: str, data: dict[str, Any]) -> str:
    if not _EVENT_NAME_RE.fullmatch(event):
        raise ValueError(f"invalid SSE event name: {event!r}")
    encoded = json.dumps(data, ensure_ascii=False, separators=(",", ":"), default=str)
    return f"event: {event}\ndata: {encoded}\n\n"
