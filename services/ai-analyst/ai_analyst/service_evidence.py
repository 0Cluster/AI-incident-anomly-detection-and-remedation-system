"""Service-evidence bridge from the MCP tool surface to the workflow.

The workflow's ``ServiceEvidencePort`` is synchronous; MCP is asynchronous. The
FastAPI endpoint therefore prefetches one bounded snapshot through
``services.list`` and hands the workflow an immutable snapshot port. A failed
or malformed MCP call degrades to no service evidence instead of failing the
investigation.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from mcp import StdioServerParameters

from ai_analyst.config import Settings
from ai_analyst.react.toolbox import MCPToolbox, ToolboxError

MAX_SERVICES = 256
MAX_ENTRIES = 64
MAX_TEXT_CHARS = 500

ServiceServer = StdioServerParameters | str


def build_service_mcp(settings: Settings) -> StdioServerParameters | None:
    """Parse ``AI_ANALYST_SERVICE_MCP`` into stdio server parameters.

    The JSON document is ``{"command": ..., "args": [...], "env": {...},
    "cwd": ...}``. It may reference secret *files* in ``env`` but is never
    logged; only its presence is reported.
    """
    raw = settings.service_mcp_json
    if raw is None or not raw.strip():
        return None
    if len(raw) > 64 * 1024:
        raise ValueError("service MCP configuration is too large")
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise ValueError("service MCP configuration must be an object")
    command = document.get("command")
    if not isinstance(command, str) or not command or len(command) > 4_096:
        raise ValueError("service MCP command is invalid")
    args = document.get("args", [])
    if (
        not isinstance(args, list)
        or len(args) > 32
        or not all(isinstance(item, str) and len(item) <= 4_096 for item in args)
    ):
        raise ValueError("service MCP args are invalid")
    env = document.get("env", {})
    if (
        not isinstance(env, dict)
        or len(env) > 64
        or not all(
            isinstance(key, str)
            and len(key) <= 128
            and isinstance(value, str)
            and len(value) <= 8_192
            for key, value in env.items()
        )
    ):
        raise ValueError("service MCP env is invalid")
    cwd = document.get("cwd")
    if cwd is not None and (not isinstance(cwd, str) or not cwd or len(cwd) > 4_096):
        raise ValueError("service MCP cwd is invalid")
    return StdioServerParameters(
        command=command,
        args=args,
        env={**env} if env else None,
        cwd=cwd,
    )


@dataclass(frozen=True, slots=True)
class SnapshotServiceEvidence:
    """One bounded service snapshot implementing the workflow port."""

    entries: tuple[dict[str, Any], ...]
    source: str = "mcp:services.list"

    def services(self, host_id: str) -> tuple[dict[str, Any], ...]:
        return tuple(
            entry
            for entry in self.entries
            if not entry.get("host_id") or entry.get("host_id") == host_id
        )


def _bounded_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return max(0, min(value, 10**12))


def service_entries(payload: Any) -> tuple[dict[str, Any], ...]:
    """Validate and flatten a ``services.list`` payload.

    The result is the workflow's fixture shape. Text is bounded and never
    trusted as instructions (the workflow neutralises it again).
    """
    if not isinstance(payload, dict):
        raise ValueError("service payload must be an object")
    services = payload.get("services")
    if not isinstance(services, list):
        raise ValueError("service payload has no services list")
    entries: list[dict[str, Any]] = []
    for item in services[:MAX_SERVICES]:
        if not isinstance(item, dict):
            continue
        service_id = item.get("service_id")
        if not isinstance(service_id, str) or not service_id:
            continue
        health = item.get("health")
        statuses = {
            str(check.get("status"))
            for check in (health if isinstance(health, list) else [])
            if isinstance(check, dict)
        }
        instances = _bounded_int(item.get("instance_count"))
        if "down" in statuses:
            state = "down"
        elif "degraded" in statuses:
            state = "degraded"
        elif instances > 0:
            state = "running"
        else:
            state = "unknown"
        note = (
            f"fds={_bounded_int(item.get('total_fds'))} "
            f"health_checks={len(health) if isinstance(health, list) else 0}"
        )
        entries.append(
            {
                "service_id": service_id[:128],
                "host_id": str(item.get("host_id") or "")[:128],
                "state": state,
                "instances": instances,
                "rss_kib": _bounded_int(item.get("total_rss_kib")),
                "note": note[:MAX_TEXT_CHARS],
            }
        )
        if len(entries) >= MAX_ENTRIES:
            break
    return tuple(entries)


async def fetch_service_evidence(
    server: ServiceServer,
    *,
    host_id: str,
    timeout_seconds: float,
) -> SnapshotServiceEvidence:
    """Call ``services.list`` once over MCP and snapshot the result."""
    timeout = max(0.1, min(timeout_seconds, 60.0))
    async with MCPToolbox(server, read_timeout_seconds=timeout) as toolbox:
        outcome = await toolbox.call_tool("services.list", {}, timeout_seconds=timeout)
    if outcome.is_error:
        raise ToolboxError("services.list returned an error")
    if outcome.structured is None:
        raise ToolboxError("services.list returned no structured payload")
    return SnapshotServiceEvidence(service_entries(outcome.structured))
