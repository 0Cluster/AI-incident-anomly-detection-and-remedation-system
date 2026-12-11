"""Service-evidence bridge from the MCP tool surface to the workflow.

The workflow's ``ServiceEvidencePort`` is synchronous; MCP is asynchronous. The
FastAPI endpoint therefore prefetches one bounded snapshot through
``services.list`` plus per-service ``services.check_health``,
``services.metrics`` and ``services.anomalies`` calls, and hands the workflow
an immutable snapshot port. Every signal call is optional: a failed or
malformed MCP call leaves that signal empty instead of failing the
investigation. All calls are read-only and tenant-scoped by the gateway.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from mcp import StdioServerParameters

from ai_analyst.config import Settings
from ai_analyst.react.toolbox import MCPToolbox, ToolboxError

MAX_SERVICES = 256
MAX_ENTRIES = 64
MAX_TEXT_CHARS = 500
MAX_SIGNAL_SERVICES = 8
MAX_HEALTH_CHECKS = 8
MAX_METRICS_PER_SERVICE = 5
MAX_ANOMALIES_PER_SERVICE = 5
MAX_LOGS_PER_SERVICE = 8
MAX_LOG_CHARS = 400
MAX_HOSTS = 32
DEFAULT_HEALTH_MAX_AGE_MS = 60_000

ServiceServer = StdioServerParameters | str


def build_service_mcp(settings: Settings) -> StdioServerParameters | None:
    """Parse ``AI_ANALYST_SERVICE_MCP_JSON`` into stdio server parameters.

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
    host_entries: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    source: str = "mcp:services.list+signals"

    def services(self, host_id: str) -> tuple[dict[str, Any], ...]:
        return tuple(
            entry
            for entry in self.entries
            if not entry.get("host_id") or entry.get("host_id") == host_id
        )

    def hosts(self) -> tuple[dict[str, Any], ...]:
        return self.host_entries

    def summary(self) -> dict[str, int | str]:
        """Bounded counts of what the snapshot actually retrieved."""
        metrics = sum(len(entry.get("metrics") or ()) for entry in self.entries)
        health = sum(len(entry.get("health") or ()) for entry in self.entries)
        anomalies = sum(len(entry.get("anomalies") or ()) for entry in self.entries)
        logs = sum(len(entry.get("logs") or ()) for entry in self.entries)
        return {
            "source": self.source,
            "services": len(self.entries),
            "hosts": len(self.host_entries),
            "metrics": metrics,
            "health": health,
            "anomalies": anomalies,
            "logs": logs,
        }


def _bounded_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return max(0, min(value, 10**12))


def _bounded_float(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return 0.0
    return max(-1e15, min(float(value), 1e15))


def _bounded_text(value: Any, limit: int) -> str:
    if not isinstance(value, str):
        return ""
    return value[:limit]


def health_signals(payload: Any) -> tuple[dict[str, Any], ...]:
    """Validate and bound a ``services.check_health`` response."""
    if not isinstance(payload, dict):
        return ()
    checks = payload.get("health")
    if not isinstance(checks, list):
        return ()
    output: list[dict[str, Any]] = []
    for item in checks[:MAX_HEALTH_CHECKS]:
        if not isinstance(item, dict):
            continue
        check_id = _bounded_text(item.get("check_id"), 128)
        if not check_id:
            continue
        output.append(
            {
                "check_id": check_id,
                "status": _bounded_text(item.get("status"), 32) or "unknown",
                "fresh": bool(item.get("fresh")),
                "age_ms": _bounded_int(item.get("age_ms")),
                "consecutive_failures": _bounded_int(item.get("consecutive_failures")),
            }
        )
    return tuple(output)


def metric_signals(payload: Any) -> tuple[dict[str, Any], ...]:
    """Validate and bound a ``services.metrics`` response."""
    if not isinstance(payload, dict):
        return ()
    metrics = payload.get("metrics")
    if not isinstance(metrics, list):
        return ()
    output: list[dict[str, Any]] = []
    for item in metrics[:MAX_METRICS_PER_SERVICE]:
        if not isinstance(item, dict):
            continue
        output.append(
            {
                "sampled_at_unix_ms": _bounded_int(item.get("sampled_at_unix_ms")),
                "cpu_percent": _bounded_float(item.get("cpu_percent")),
                "rss_kib": _bounded_int(item.get("rss_kib")),
                "threads": _bounded_int(item.get("threads")),
                "fd_count": _bounded_int(item.get("fd_count")),
            }
        )
    return tuple(output)


def anomaly_signals(payload: Any) -> tuple[dict[str, Any], ...]:
    """Validate and bound a ``services.anomalies`` response."""
    if not isinstance(payload, dict):
        return ()
    anomalies = payload.get("anomalies")
    if not isinstance(anomalies, list):
        return ()
    output: list[dict[str, Any]] = []
    for item in anomalies[:MAX_ANOMALIES_PER_SERVICE]:
        if not isinstance(item, dict):
            continue
        metric = _bounded_text(item.get("metric"), 64)
        if not metric:
            continue
        output.append(
            {
                "metric": metric,
                "value": _bounded_float(item.get("value")),
                "baseline": _bounded_float(item.get("baseline")),
                "sampled_at_unix_ms": _bounded_int(item.get("sampled_at_unix_ms")),
            }
        )
    return tuple(output)


def log_signals(payload: Any) -> tuple[dict[str, Any], ...]:
    """Validate and bound a ``services.logs`` response.

    Lines are untrusted evidence. They are truncated, control characters are
    neutralised by the gateway, and the workflow marks them as tool output.
    """
    if not isinstance(payload, dict):
        return ()
    lines = payload.get("lines")
    if not isinstance(lines, list):
        return ()
    output: list[dict[str, Any]] = []
    for item in lines[:MAX_LOGS_PER_SERVICE]:
        if not isinstance(item, dict):
            continue
        text = _bounded_text(item.get("line"), MAX_LOG_CHARS)
        if not text:
            continue
        output.append(
            {
                "source": _bounded_text(item.get("source"), 128),
                "observed_at_unix_ms": _bounded_int(item.get("observed_at_unix_ms")),
                "line": text,
            }
        )
    return tuple(output)


def host_entries(payload: Any) -> tuple[dict[str, Any], ...]:
    """Validate and bound a ``hosts.list`` response."""
    if not isinstance(payload, dict):
        return ()
    hosts = payload.get("hosts")
    if not isinstance(hosts, list):
        return ()
    output: list[dict[str, Any]] = []
    for item in hosts[:MAX_HOSTS]:
        if not isinstance(item, dict):
            continue
        host_id = _bounded_text(item.get("host_id"), 128)
        if not host_id:
            continue
        agents = item.get("agents")
        output.append(
            {
                "host_id": host_id,
                "environment": _bounded_text(item.get("environment"), 64),
                "agents": len(agents) if isinstance(agents, list) else 0,
            }
        )
    return tuple(output)


async def _call(
    toolbox: MCPToolbox, name: str, arguments: dict[str, Any], budget_seconds: float
) -> Any:
    """Call one read-only tool, returning its structured payload or ``None``."""
    try:
        outcome = await toolbox.call_tool(name, arguments, timeout_seconds=budget_seconds)
    except Exception:  # noqa: BLE001 - an optional signal is not a dependency
        return None
    if outcome.is_error or outcome.structured is None:
        return None
    return outcome.structured


async def _enrich(toolbox: MCPToolbox, entry: dict[str, Any], budget_seconds: float) -> None:
    service_id = entry["service_id"]
    health = await _call(
        toolbox,
        "services.check_health",
        {"service_id": service_id, "max_age_ms": DEFAULT_HEALTH_MAX_AGE_MS},
        budget_seconds,
    )
    checks = health_signals(health)
    if checks:
        entry["health"] = checks
    metrics = await _call(
        toolbox,
        "services.metrics",
        {"service_id": service_id, "limit": MAX_METRICS_PER_SERVICE},
        budget_seconds,
    )
    samples = metric_signals(metrics)
    if samples:
        entry["metrics"] = samples
    anomalies = await _call(
        toolbox,
        "services.anomalies",
        {"service_id": service_id},
        budget_seconds,
    )
    outliers = anomaly_signals(anomalies)
    if outliers:
        entry["anomalies"] = outliers
    logs = await _call(
        toolbox,
        "services.logs",
        {"service_id": service_id, "limit": MAX_LOGS_PER_SERVICE},
        budget_seconds,
    )
    excerpts = log_signals(logs)
    if excerpts:
        entry["logs"] = excerpts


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
    """Snapshot inventory plus bounded health, metric, outlier and log signals.

    ``services.list`` and ``hosts.list`` are fetched once; the first
    ``MAX_SIGNAL_SERVICES`` services also get one bounded call each to
    ``services.check_health``, ``services.metrics``, ``services.anomalies`` and
    ``services.logs``. Any individual failure is dropped without failing the
    snapshot.
    """
    timeout = max(0.1, min(timeout_seconds, 60.0))
    async with MCPToolbox(server, read_timeout_seconds=timeout) as toolbox:
        outcome = await toolbox.call_tool("services.list", {}, timeout_seconds=timeout)
        if outcome.is_error:
            raise ToolboxError("services.list returned an error")
        if outcome.structured is None:
            raise ToolboxError("services.list returned no structured payload")
        entries = list(service_entries(outcome.structured))
        hosts = host_entries(await _call(toolbox, "hosts.list", {}, timeout))
        for entry in entries[:MAX_SIGNAL_SERVICES]:
            await _enrich(toolbox, entry, timeout)
    return SnapshotServiceEvidence(tuple(entries), host_entries=hosts)
