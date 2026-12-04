"""Bounded ReAct runtime with host-owned budgets, validation, and policy."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from jsonschema.exceptions import ValidationError as JsonSchemaValidationError
from pydantic import ValidationError

from ai_analyst.models import AuthContext, ContextBundle, IncidentAnalysisRequest
from ai_analyst.platform_mcp.redaction import redact_data, redact_text
from ai_analyst.react.models import (
    InvestigationReport,
    InvestigationRun,
    InvestigationStatus,
    ObservationStatus,
    ReportEvidence,
    ReportFinding,
    ToolObservation,
    ToolSpec,
)
from ai_analyst.react.planner import (
    PlannerState,
    ReActPlanner,
)
from ai_analyst.react.settings import ReActSettings
from ai_analyst.react.toolbox import Toolbox, ToolCallOutcome
from ai_analyst.telemetry import tenant_hash

logger = logging.getLogger(__name__)

ALLOWED_TOOL_NAMES = frozenset(
    {
        "get_kafka_consumer_lag",
        "inspect_mysql_locks",
        "get_recent_error_events",
    }
)

_ERROR_PREFIX = re.compile(r"^Error executing tool [^:]+:\s*", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class InvestigationInput:
    request: IncidentAnalysisRequest
    auth: AuthContext
    context: ContextBundle
    retrieved_at: datetime


@dataclass(frozen=True, slots=True)
class _Finalization:
    report: InvestigationReport
    status: InvestigationStatus
    limitations: list[str]


def _canonical_arguments(arguments: dict[str, Any]) -> str:
    return json.dumps(
        arguments, sort_keys=True, ensure_ascii=False, default=str, separators=(",", ":")
    )


def _safe_error_text(text: str) -> str:
    cleaned = _ERROR_PREFIX.sub("", text.strip())
    return redact_text(cleaned)[:500]


def _normalize_payload(outcome: ToolCallOutcome) -> tuple[Any | None, str, bool]:
    if outcome.structured is None:
        text = redact_text(outcome.text)
        return None, text[:16_000], len(text) > 16_000
    redacted = redact_data(outcome.structured)
    try:
        preview = json.dumps(redacted, ensure_ascii=False, default=str, separators=(",", ":"))
    except (TypeError, ValueError):
        text = redact_text(outcome.text)
        return None, text[:16_000], len(text) > 16_000
    return redacted, preview, False


def _source_timestamp(payload: Any) -> datetime | None:
    if not isinstance(payload, dict):
        return None
    value = payload.get("observed_at")
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _source_name(payload: Any) -> str:
    if not isinstance(payload, dict):
        return "mcp_tool"
    source = payload.get("source")
    if isinstance(source, dict):
        name = source.get("name")
        if isinstance(name, str) and name:
            return redact_text(name)[:256]
    return "mcp_tool"


def _is_empty_payload(payload: Any) -> bool:
    if payload is None:
        return True
    if isinstance(payload, list):
        return not payload
    if isinstance(payload, dict):
        for key in ("events", "locks", "partitions"):
            value = payload.get(key)
            if isinstance(value, list):
                return not value
    return False


def _has_meaningful_evidence(observation: ToolObservation) -> bool:
    """A no-data or failed call is not support for a confirmed root cause."""

    if observation.status is not ObservationStatus.OK or observation.evidence_id is None:
        return False
    return observation.truncated or not _is_empty_payload(observation.payload)


def _report_evidence(
    context: ContextBundle,
    observations: list[ToolObservation],
    retrieved_at: datetime,
) -> list[ReportEvidence]:
    evidence: list[ReportEvidence] = []
    for source in context.sources:
        evidence.append(
            ReportEvidence(
                evidence_id=source.source_id,
                kind="runbook",
                label=f"{source.title} / {source.section}"[:256],
                source=f"{source.source_uri} (version {source.version})"[:256],
                source_timestamp=retrieved_at,
            )
        )
    for observation in observations:
        if observation.evidence_id is None or observation.status is not ObservationStatus.OK:
            continue
        evidence.append(
            ReportEvidence(
                evidence_id=observation.evidence_id,
                kind="tool",
                label=observation.tool,
                source=_source_name(observation.payload),
                source_timestamp=observation.source_timestamp,
            )
        )
    return evidence


class ReActRuntime:
    """Host-side agent loop.

    The runtime, not the MCP server or planner, owns the allowlist, hop count,
    shared monotonic deadline, duplicate suppression, schema validation,
    observation truncation, and final-report policy.
    """

    def __init__(
        self,
        settings: ReActSettings,
        planner: ReActPlanner,
        toolbox: Toolbox,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._settings = settings
        self._planner = planner
        self._toolbox = toolbox
        self._clock = clock

    async def run(self, data: InvestigationInput) -> InvestigationRun:
        run_id = uuid.uuid4().hex
        started = self._clock()
        deadline = started + self._settings.deadline_seconds
        observations: list[ToolObservation] = []
        seen_calls: set[str] = set()
        hops_attempted = 0
        dispatched = 0
        timed_out = False
        prompt_truncated = False
        toolbox_error: str | None = None
        planner_error: str | None = None
        final_required = False
        report: InvestigationReport | None = None
        status = InvestigationStatus.INCOMPLETE
        limitations: list[str] = []
        discovered: tuple[ToolSpec, ...] = ()
        validators: dict[str, Draft202012Validator] = {}

        logger.info(
            "investigation started",
            extra={
                "event": "investigation_started",
                "run_id": run_id,
                "tenant_hash": tenant_hash(data.auth.tenant_id),
                "deadline_seconds": self._settings.deadline_seconds,
                "max_tool_hops": self._settings.max_tool_hops,
            },
        )

        try:
            remaining = deadline - self._clock()
            if remaining <= 0:
                timed_out = True
                toolbox_error = "deadline expired before tool discovery"
            else:
                try:
                    async with asyncio.timeout(remaining):
                        discovered_all = await self._toolbox.list_tools()
                except TimeoutError:
                    timed_out = True
                    toolbox_error = "tool discovery exceeded the shared deadline"
                except Exception as exc:  # noqa: BLE001 - MCP boundary
                    toolbox_error = "tool discovery failed"
                    logger.warning(
                        "tool discovery failed",
                        extra={
                            "event": "tool_discovery_failed",
                            "run_id": run_id,
                            "tenant_hash": tenant_hash(data.auth.tenant_id),
                            "error_type": type(exc).__name__,
                        },
                    )
                else:
                    discovered = tuple(
                        tool for tool in discovered_all if tool.name in ALLOWED_TOOL_NAMES
                    )[: self._settings.max_tools]
                    for tool in discovered:
                        schema = self._strict_schema(tool.input_schema)
                        try:
                            validators[tool.name] = Draft202012Validator(schema)
                        except SchemaError:
                            toolbox_error = f"tool {tool.name!r} has an invalid input schema"
                            discovered = ()
                            break
                    if not discovered:
                        toolbox_error = toolbox_error or "MCP server exposed no allowlisted tools"
                    else:
                        logger.info(
                            "tool discovery completed",
                            extra={
                                "event": "tool_discovery_completed",
                                "run_id": run_id,
                                "tenant_hash": tenant_hash(data.auth.tenant_id),
                                "tool_count": len(discovered),
                            },
                        )

            turns = 0
            while (
                not timed_out and toolbox_error is None and turns < self._settings.max_tool_hops + 2
            ):
                turns += 1
                remaining = deadline - self._clock()
                if remaining <= 0:
                    timed_out = True
                    break
                state = PlannerState(
                    run_id=run_id,
                    request=data.request,
                    tenant_id=data.auth.tenant_id,
                    context=data.context,
                    retrieved_at=data.retrieved_at,
                    tools=discovered,
                    observations=tuple(observations),
                    hops_used=hops_attempted,
                    max_hops=self._settings.max_tool_hops,
                    remaining_seconds=remaining,
                    final_required=final_required,
                )
                try:
                    async with asyncio.timeout(remaining):
                        action = await self._planner.next_action(state, deadline=deadline)
                except TimeoutError:
                    timed_out = True
                    break
                except Exception as exc:  # noqa: BLE001 - planner/provider boundary
                    if getattr(self._planner, "last_prompt_truncated", False):
                        prompt_truncated = True
                    planner_error = "planner output was unavailable or invalid"
                    logger.warning(
                        "planner failed",
                        extra={
                            "event": "planner_failed",
                            "run_id": run_id,
                            "tenant_hash": tenant_hash(data.auth.tenant_id),
                            "error_type": type(exc).__name__,
                            "hop": hops_attempted,
                        },
                    )
                    break

                if getattr(self._planner, "last_prompt_truncated", False):
                    prompt_truncated = True

                if deadline - self._clock() <= 0:
                    timed_out = True
                    break

                if action.report is not None:
                    try:
                        final = self._finalize_report(
                            action.report,
                            data,
                            observations,
                            run_id=run_id,
                        )
                    except (ValueError, ValidationError) as exc:
                        planner_error = "final report failed evidence-policy validation"
                        logger.warning(
                            "final report rejected",
                            extra={
                                "event": "final_report_rejected",
                                "run_id": run_id,
                                "tenant_hash": tenant_hash(data.auth.tenant_id),
                                "error_type": type(exc).__name__,
                            },
                        )
                        break
                    report = final.report
                    status = final.status
                    limitations.extend(final.limitations)
                    break

                if final_required or hops_attempted >= self._settings.max_tool_hops:
                    observations.append(
                        ToolObservation(
                            tool=action.tool or "unknown",
                            status=ObservationStatus.HOP_BUDGET_EXHAUSTED,
                            message="tool call blocked because the five-hop budget is exhausted",
                            arguments=action.arguments or {},
                        )
                    )
                    final_required = True
                    break

                hops_attempted += 1
                tool_name = action.tool or ""
                arguments = action.arguments or {}
                canonical = _canonical_arguments(arguments)
                call_key = f"{tool_name}\x00{canonical}"
                if tool_name not in ALLOWED_TOOL_NAMES or tool_name not in validators:
                    observations.append(
                        ToolObservation(
                            tool=tool_name or "unknown",
                            status=ObservationStatus.UNKNOWN_TOOL,
                            message="tool name is not registered by the host allowlist",
                            arguments=redact_data(arguments),
                        )
                    )
                    self._log_observation(
                        run_id, data.auth.tenant_id, observations[-1], hops_attempted
                    )
                    continue
                if call_key in seen_calls:
                    observations.append(
                        ToolObservation(
                            tool=tool_name,
                            status=ObservationStatus.DUPLICATE_CALL,
                            message="identical tool call already attempted",
                            arguments=redact_data(arguments),
                        )
                    )
                    self._log_observation(
                        run_id, data.auth.tenant_id, observations[-1], hops_attempted
                    )
                    continue
                seen_calls.add(call_key)
                try:
                    validators[tool_name].validate(arguments)
                except JsonSchemaValidationError:
                    observations.append(
                        ToolObservation(
                            tool=tool_name,
                            status=ObservationStatus.INVALID_ARGUMENTS,
                            message="arguments did not match the discovered JSON Schema",
                            arguments=redact_data(arguments),
                        )
                    )
                    self._log_observation(
                        run_id, data.auth.tenant_id, observations[-1], hops_attempted
                    )
                    continue

                remaining = deadline - self._clock()
                if remaining <= 0:
                    timed_out = True
                    break
                tool_timeout = min(self._settings.tool_timeout_seconds, remaining)
                call_started = self._clock()
                dispatched += 1
                observation: ToolObservation
                try:
                    async with asyncio.timeout(tool_timeout):
                        outcome = await self._toolbox.call_tool(
                            tool_name,
                            arguments,
                            timeout_seconds=tool_timeout,
                        )
                except TimeoutError:
                    timed_out = timed_out or (deadline - self._clock() <= 0)
                    observation = ToolObservation(
                        tool=tool_name,
                        status=ObservationStatus.TOOL_TIMEOUT,
                        message="tool exceeded its per-tool timeout",
                        arguments=redact_data(arguments),
                        latency_ms=int((self._clock() - call_started) * 1000),
                    )
                except Exception as exc:  # noqa: BLE001 - MCP transport boundary
                    observation = ToolObservation(
                        tool=tool_name,
                        status=ObservationStatus.TOOL_UNAVAILABLE,
                        message=f"tool transport failed: {type(exc).__name__}",
                        arguments=redact_data(arguments),
                        latency_ms=int((self._clock() - call_started) * 1000),
                    )
                else:
                    latency_ms = int((self._clock() - call_started) * 1000)
                    if outcome.is_error:
                        error_text = _safe_error_text(outcome.text)
                        lowered = error_text.lower()
                        if "dependency_unavailable" in lowered:
                            observation_status = ObservationStatus.TOOL_UNAVAILABLE
                        elif "tool_timeout" in lowered:
                            observation_status = ObservationStatus.TOOL_TIMEOUT
                        else:
                            observation_status = ObservationStatus.TOOL_ERROR
                        observation = ToolObservation(
                            tool=tool_name,
                            status=observation_status,
                            message=error_text or "tool returned an error",
                            arguments=redact_data(arguments),
                            latency_ms=latency_ms,
                        )
                    else:
                        payload, preview, truncated = _normalize_payload(outcome)
                        source_timestamp = _source_timestamp(payload)
                        if len(preview) > self._settings.max_observation_chars:
                            preview = (
                                preview[: self._settings.max_observation_chars] + "...[truncated]"
                            )
                            payload = None
                            truncated = True
                        evidence_number = sum(1 for item in observations if item.evidence_id) + 1
                        observation = ToolObservation(
                            tool=tool_name,
                            status=ObservationStatus.OK,
                            message=(
                                "observation truncated to the configured bound"
                                if truncated
                                else (
                                    "no matching data"
                                    if _is_empty_payload(payload)
                                    else "observation collected"
                                )
                            ),
                            arguments=redact_data(arguments),
                            payload=payload,
                            preview=preview,
                            truncated=truncated,
                            latency_ms=latency_ms,
                            source_timestamp=source_timestamp,
                            evidence_id=f"E{evidence_number}",
                        )
                observations.append(observation)
                self._log_observation(run_id, data.auth.tenant_id, observation, hops_attempted)

                if deadline - self._clock() <= 0:
                    timed_out = True
                    break
                if hops_attempted >= self._settings.max_tool_hops:
                    final_required = True

            if report is None:
                reason = (
                    "shared deadline expired"
                    if timed_out
                    else planner_error
                    or toolbox_error
                    or "planner did not produce a final report within the hop budget"
                )
                final = self._fallback_report(
                    data,
                    observations,
                    reason=reason,
                    timed_out=timed_out,
                    planner_error=planner_error,
                    toolbox_error=toolbox_error,
                )
                report = final.report
                status = final.status
                limitations.extend(final.limitations)

        finally:
            duration_ms = int((self._clock() - started) * 1000)
            logger.info(
                "investigation finished",
                extra={
                    "event": "investigation_finished",
                    "run_id": run_id,
                    "tenant_hash": tenant_hash(data.auth.tenant_id),
                    "status": status.value,
                    "hops_attempted": hops_attempted,
                    "tool_calls_dispatched": dispatched,
                    "evidence_count": sum(
                        1 for observation in observations if observation.evidence_id is not None
                    ),
                    "duration_ms": duration_ms,
                    "timed_out": timed_out,
                },
            )

        assert report is not None
        return InvestigationRun(
            run_id=run_id,
            status=status,
            report=report,
            observations=observations,
            hops_attempted=hops_attempted,
            tool_calls_dispatched=dispatched,
            deadline_seconds=self._settings.deadline_seconds,
            duration_ms=int((self._clock() - started) * 1000),
            timed_out=timed_out,
            prompt_truncated=prompt_truncated
            or data.context.truncated
            or any(item.truncated for item in observations),
            context_source_ids=[source.source_id for source in data.context.sources],
            discovered_tools=[tool.name for tool in discovered],
            limitations=limitations,
        )

    @staticmethod
    def _strict_schema(schema: dict[str, Any]) -> dict[str, Any]:
        bounded: Any = json.loads(json.dumps(schema, ensure_ascii=False, default=str))
        if not isinstance(bounded, dict):
            raise ValueError("tool input schema must be a JSON object")
        if bounded.get("type") == "object" or "properties" in bounded:
            # Never let a discovered server schema re-enable unvalidated extra
            # arguments. Host policy is authoritative.
            bounded["additionalProperties"] = False
        return bounded

    def _log_observation(
        self,
        run_id: str,
        tenant_id: str,
        observation: ToolObservation,
        hop: int,
    ) -> None:
        logger.info(
            "tool hop",
            extra={
                "event": "tool_hop",
                "run_id": run_id,
                "tenant_hash": tenant_hash(tenant_id),
                "tool": observation.tool,
                "status": observation.status.value,
                "latency_ms": observation.latency_ms,
                "hop": hop,
            },
        )

    def _finalize_report(
        self,
        report: InvestigationReport,
        data: InvestigationInput,
        observations: list[ToolObservation],
        *,
        run_id: str,
    ) -> _Finalization:
        evidence = _report_evidence(data.context, observations, data.retrieved_at)
        allowed_ids = {item.evidence_id for item in evidence}
        supporting_tool_evidence = {
            observation.evidence_id
            for observation in observations
            if _has_meaningful_evidence(observation)
        }

        for finding in report.findings:
            unknown = [item for item in finding.evidence_ids if item not in allowed_ids]
            if unknown:
                raise ValueError("final report cited evidence IDs that were not observed")

        redacted = InvestigationReport.model_validate(redact_data(report.model_dump(mode="json")))
        redacted.evidence = evidence
        limitations: list[str] = []
        if not redacted.findings:
            redacted.findings.append(
                ReportFinding(
                    statement="No diagnostic finding was established from the available evidence.",
                    evidence_ids=[],
                    confidence="low",
                )
            )
        if not redacted.uncertainty:
            redacted.uncertainty.append(
                "The collected observations are point-in-time and may not cover the full "
                "incident window."
            )
        if not redacted.suggested_next_checks:
            redacted.suggested_next_checks.append(
                "Compare the collected evidence with the incident window using approved tooling."
            )
        downgraded_findings = False
        for finding in redacted.findings:
            if finding.confidence == "high" and not any(
                item in supporting_tool_evidence for item in finding.evidence_ids
            ):
                finding.confidence = "medium"
                downgraded_findings = True
        if downgraded_findings:
            if len(redacted.uncertainty) < 10:
                redacted.uncertainty.append(
                    "A high-confidence finding was downgraded because it did not cite a "
                    "successful diagnostic tool observation with usable data."
                )
            limitations.append("high-confidence finding lacked tool evidence")
        if redacted.root_cause_status == "confirmed":
            supported_high_confidence = any(
                finding.confidence == "high"
                and any(item in supporting_tool_evidence for item in finding.evidence_ids)
                for finding in redacted.findings
            )
            if not supported_high_confidence:
                redacted.root_cause_status = "not_confirmed"
                if len(redacted.uncertainty) < 10:
                    redacted.uncertainty.append(
                        "A confirmed root cause was downgraded because no high-confidence finding "
                        "cited a successful diagnostic tool observation with usable data."
                    )
                limitations.append("root cause confirmation required tool evidence")
        if not supporting_tool_evidence:
            if redacted.root_cause_status == "confirmed":
                redacted.root_cause_status = "not_confirmed"
                limitations.append("no usable diagnostic tool evidence was collected")
            if len(redacted.uncertainty) < 10:
                redacted.uncertainty.append(
                    "No usable diagnostic tool evidence was collected; runbook context alone "
                    "cannot confirm a live root cause."
                )
        status = InvestigationStatus.COMPLETED
        if not supporting_tool_evidence and not data.context.sources:
            status = InvestigationStatus.INCOMPLETE
        logger.info(
            "final report accepted",
            extra={
                "event": "final_report_accepted",
                "run_id": run_id,
                "status": status.value,
                "finding_count": len(redacted.findings),
                "evidence_count": len(evidence),
            },
        )
        return _Finalization(report=redacted, status=status, limitations=limitations)

    def _fallback_report(
        self,
        data: InvestigationInput,
        observations: list[ToolObservation],
        *,
        reason: str,
        timed_out: bool,
        planner_error: str | None,
        toolbox_error: str | None,
    ) -> _Finalization:
        evidence = _report_evidence(data.context, observations, data.retrieved_at)
        findings: list[ReportFinding] = []
        for observation in observations:
            if observation.status is ObservationStatus.OK and observation.evidence_id is not None:
                if observation.truncated:
                    statement = (
                        f"{observation.tool} returned truncated bounded diagnostic evidence."
                    )
                elif _is_empty_payload(observation.payload):
                    statement = f"{observation.tool} returned no matching data."
                else:
                    statement = f"{observation.tool} returned bounded diagnostic evidence."
                findings.append(
                    ReportFinding(
                        statement=statement,
                        evidence_ids=[observation.evidence_id],
                        confidence="low",
                    )
                )
        if data.context.sources:
            findings.append(
                ReportFinding(
                    statement="Runbook evidence was retrieved but no root cause is confirmed.",
                    evidence_ids=[source.source_id for source in data.context.sources[:3]],
                    confidence="low",
                )
            )
        uncertainty = [
            f"Investigation did not complete normally: {reason}.",
            "Tool observations are point-in-time and limited to the configured "
            "read-only resources.",
        ]
        if timed_out:
            uncertainty.append("The shared 15-second (or test-configured) deadline expired.")
        if planner_error:
            uncertainty.append("The planner output was unavailable or failed validation.")
        if toolbox_error:
            uncertainty.append("MCP tool discovery or transport was unavailable.")
        next_checks = [
            "Review MCP server availability and the read-only credential/allowlist configuration.",
            "Compare error, lag, and lock timestamps with the incident window using "
            "approved tooling.",
        ]
        limitations: list[str] = []
        if timed_out:
            limitations.append("run timed out")
        if planner_error:
            limitations.append("planner failed")
        if toolbox_error:
            limitations.append("toolbox unavailable")
        report = InvestigationReport(
            summary=f"Investigation incomplete: {reason}.",
            root_cause_status="not_confirmed",
            findings=findings,
            evidence=evidence,
            uncertainty=uncertainty,
            suggested_next_checks=next_checks,
        )
        report = InvestigationReport.model_validate(redact_data(report.model_dump(mode="json")))
        status = InvestigationStatus.TIMEOUT if timed_out else InvestigationStatus.INCOMPLETE
        if toolbox_error and not timed_out:
            status = InvestigationStatus.TOOLBOX_ERROR
        elif planner_error and not timed_out:
            status = InvestigationStatus.PLANNER_ERROR
        return _Finalization(report=report, status=status, limitations=limitations)
