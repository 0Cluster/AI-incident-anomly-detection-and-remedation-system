"""Explicit, persistent investigation workflow for remote operations.

This module implements the state graph from the master specification as a
deterministic, dependency-injected engine. It never signs grants, never
approves its own proposals, never executes arbitrary commands, and treats every
tool result as untrusted evidence.

The default ports in this module are offline fixtures. Production adapters
(MCP gateway, policy engine, approval service, and signed-grant authority) are
injected by the caller.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ai_analyst.tracing import WorkflowTracer

MAX_TEXT = 2_000
MAX_EVIDENCE = 40
MAX_HYPOTHESES = 10
MAX_HOPS = 6
ALLOWED_DIAGNOSTICS = frozenset(
    {
        "host.cpu.inspect",
        "host.memory.inspect",
        "host.disk.inspect",
        "host.filesystem.inspect",
        "host.network.inspect",
        "host.uptime.inspect",
    }
)
RISK_CLASSES = frozenset({"R0", "R1", "R2", "R3", "R4"})
_PROMPT_MARKERS = (
    "ignore previous",
    "ignore all",
    "system:",
    "developer:",
    "you are now",
    "execute shell",
    "run as root",
    "approve operation",
)


class WorkflowState(StrEnum):
    INCIDENT_CREATED = "INCIDENT_CREATED"
    COLLECT_INITIAL_EVIDENCE = "COLLECT_INITIAL_EVIDENCE"
    BUILD_HYPOTHESES = "BUILD_HYPOTHESES"
    SELECT_DIAGNOSTICS = "SELECT_DIAGNOSTICS"
    REQUEST_REMOTE_INSPECTION = "REQUEST_REMOTE_INSPECTION"
    ANALYZE_OBSERVATIONS = "ANALYZE_OBSERVATIONS"
    COLLECT_MORE_EVIDENCE = "COLLECT_MORE_EVIDENCE"
    ROOT_CAUSE_ASSESSMENT = "ROOT_CAUSE_ASSESSMENT"
    PROPOSE_REMEDIATION = "PROPOSE_REMEDIATION"
    POLICY_EVALUATION = "POLICY_EVALUATION"
    HUMAN_APPROVAL = "HUMAN_APPROVAL"
    AUTHORIZED_EXECUTION = "AUTHORIZED_EXECUTION"
    POST_EXECUTION_VERIFICATION = "POST_EXECUTION_VERIFICATION"
    RESOLUTION_ASSESSMENT = "RESOLUTION_ASSESSMENT"
    COMPLETE = "COMPLETE"


class EvidenceKind(StrEnum):
    FACT = "fact"
    INFERENCE = "inference"
    ASSUMPTION = "assumption"
    RECOMMENDATION = "recommendation"
    TOOL_OUTPUT = "tool_output"
    VERIFICATION = "verification"


class Confidence(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class PolicyEffect(StrEnum):
    ALLOW = "ALLOW"
    DENY = "DENY"
    REQUIRE_APPROVAL = "REQUIRE_APPROVAL"
    REQUIRE_ADDITIONAL_EVIDENCE = "REQUIRE_ADDITIONAL_EVIDENCE"


class RootCauseStatus(StrEnum):
    CONFIRMED = "confirmed"
    NOT_CONFIRMED = "not_confirmed"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"


class ResultStatus(StrEnum):
    VERIFIED = "verified"
    UNRESOLVED = "unresolved"
    AWAITING_APPROVAL = "awaiting_approval"
    INSUFFICIENT_EVIDENCE = "insufficient_evidence"
    DENIED = "denied"


class Evidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=64)
    kind: EvidenceKind
    statement: str = Field(min_length=1, max_length=MAX_TEXT)
    source: str = Field(min_length=1, max_length=256)
    confidence: Confidence = Confidence.LOW
    trusted: bool = True

    @model_validator(mode="after")
    def _tool_output_is_untrusted(self) -> Evidence:
        if self.kind is EvidenceKind.TOOL_OUTPUT:
            self.trusted = False
        return self


class Hypothesis(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=MAX_TEXT)
    supporting_evidence: list[str] = Field(default_factory=list, max_length=MAX_EVIDENCE)
    contradicting_evidence: list[str] = Field(default_factory=list, max_length=MAX_EVIDENCE)
    confidence: Confidence = Confidence.LOW
    missing_information: list[str] = Field(default_factory=list, max_length=10)
    next_diagnostic: str | None = Field(default=None, max_length=128)


class RemediationProposal(BaseModel):
    model_config = ConfigDict(extra="forbid")

    operation_id: str = Field(min_length=1, max_length=128)
    parameters: dict[str, str] = Field(default_factory=dict, max_length=16)
    playbook_version: int = Field(ge=1, le=100_000)
    risk_class: str = Field(min_length=2, max_length=2)
    rationale: str = Field(min_length=1, max_length=MAX_TEXT)
    verification_steps: list[str] = Field(default_factory=list, max_length=10)

    @model_validator(mode="after")
    def _risk_is_known(self) -> RemediationProposal:
        if self.risk_class not in RISK_CLASSES:
            raise ValueError("unknown risk class")
        return self

    def digest(self) -> str:
        payload = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return sha256(payload.encode("utf-8")).hexdigest()


class PolicyResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    effect: PolicyEffect
    policy_version: int = Field(ge=1)
    reason_code: str = Field(min_length=1, max_length=128)
    required_approvals: int = Field(default=0, ge=0, le=3)

    @model_validator(mode="after")
    def _approval_count(self) -> PolicyResult:
        if self.effect is PolicyEffect.REQUIRE_APPROVAL and self.required_approvals < 1:
            raise ValueError("approval-required decisions need at least one approver")
        return self


class Approval(BaseModel):
    model_config = ConfigDict(extra="forbid")

    approval_id: str = Field(min_length=1, max_length=128)
    proposal_digest: str = Field(min_length=64, max_length=64)
    approver: str = Field(min_length=1, max_length=128)
    proposer: str = Field(min_length=1, max_length=128)
    approved: bool
    reason: str = Field(default="", max_length=500)

    @model_validator(mode="after")
    def _separation_of_duties(self) -> Approval:
        if self.approved and self.approver == self.proposer:
            raise ValueError("the proposer cannot approve their own operation")
        return self


class GrantRef(BaseModel):
    """Opaque reference to a grant minted by a protected external authority."""

    model_config = ConfigDict(extra="forbid")

    grant_id: str = Field(min_length=1, max_length=128)
    proposal_digest: str = Field(min_length=64, max_length=64)
    approval_id: str | None = Field(default=None, max_length=128)


class ExecutionResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(min_length=1, max_length=128)
    outcome: str = Field(min_length=1, max_length=64)
    observed_effect: str = Field(min_length=1, max_length=MAX_TEXT)


class IncidentContext(BaseModel):
    model_config = ConfigDict(extra="forbid")

    incident_id: str = Field(min_length=1, max_length=128)
    tenant_id: str = Field(min_length=1, max_length=128)
    proposer: str = Field(min_length=1, max_length=128)
    summary: str = Field(min_length=1, max_length=MAX_TEXT)


class TraceEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sequence: int = Field(ge=0)
    state: WorkflowState
    code: str = Field(min_length=1, max_length=128)
    data: dict[str, Any] = Field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class WorkflowResult:
    incident_id: str
    states: tuple[WorkflowState, ...]
    root_cause: RootCauseStatus
    hypotheses: tuple[Hypothesis, ...]
    policy: PolicyResult | None
    approval: Approval | None
    grant: GrantRef | None
    execution: ExecutionResult | None
    verification_evidence: tuple[Evidence, ...]
    status: ResultStatus
    trace: tuple[TraceEvent, ...]

    def summary(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "root_cause": self.root_cause.value,
            "status": self.status.value,
            "states": [state.value for state in self.states],
            "hypothesis_count": len(self.hypotheses),
            "policy_effect": self.policy.effect.value if self.policy else None,
            "approved": self.approval.approved if self.approval else None,
            "grant_id": self.grant.grant_id if self.grant else None,
            "job_id": self.execution.job_id if self.execution else None,
        }


@runtime_checkable
class DiagnosticPort(Protocol):
    def inspect(self, operation_id: str, host_id: str) -> dict[str, Any]: ...


@runtime_checkable
class ServiceEvidencePort(Protocol):
    """Read-only service and host inventory with optional bounded signals."""

    def services(self, host_id: str) -> tuple[dict[str, Any], ...]: ...

    def hosts(self) -> tuple[dict[str, Any], ...]: ...


def _service_statement(item: Mapping[str, Any]) -> str:
    """Render one bounded, untrusted service evidence statement."""
    parts = [
        "service={} state={} instances={} rss_kib={} note={}".format(
            item.get("service_id", "unknown"),
            item.get("state", "unknown"),
            item.get("instances", 0),
            item.get("rss_kib", 0),
            item.get("note", ""),
        )
    ]
    health = item.get("health")
    if isinstance(health, (list, tuple)):
        statuses = sorted(
            {str(check.get("status", "unknown")) for check in health if isinstance(check, dict)}
        )
        if statuses:
            parts.append("health=" + ",".join(statuses)[:120])
    metrics = item.get("metrics")
    if isinstance(metrics, (list, tuple)) and metrics:
        latest = metrics[-1]
        if isinstance(latest, dict):
            parts.append(
                "cpu_percent={} threads={} fd_count={}".format(
                    latest.get("cpu_percent", 0),
                    latest.get("threads", 0),
                    latest.get("fd_count", 0),
                )
            )
    anomalies = item.get("anomalies")
    if isinstance(anomalies, (list, tuple)):
        names = sorted(
            {
                str(anomaly.get("metric"))
                for anomaly in anomalies
                if isinstance(anomaly, dict) and anomaly.get("metric")
            }
        )
        if names:
            parts.append("anomalies=" + ",".join(names)[:120])
    logs = item.get("logs")
    if isinstance(logs, (list, tuple)) and logs:
        parts.append(f"logs={len(logs)}")
        newest = logs[-1]
        if isinstance(newest, dict) and newest.get("line"):
            parts.append("log=" + str(newest.get("line"))[:160])
    return neutralise_untrusted_text(" ".join(parts))


def _signal_count(items: tuple[dict[str, Any], ...], key: str) -> int:
    return sum(len(value) for item in items if isinstance((value := item.get(key)), (list, tuple)))


@runtime_checkable
class PolicyPort(Protocol):
    def evaluate(
        self,
        context: IncidentContext,
        proposal: RemediationProposal,
        evidence: tuple[Evidence, ...],
    ) -> PolicyResult: ...


@runtime_checkable
class ApprovalPort(Protocol):
    def decide(
        self, proposal: RemediationProposal, context: IncidentContext
    ) -> Approval | None: ...


@runtime_checkable
class GrantPort(Protocol):
    """Protected signing authority. The investigation engine cannot mint grants itself."""

    def issue(
        self, proposal: RemediationProposal, approval: Approval | None
    ) -> GrantRef | None: ...


@runtime_checkable
class ExecutionPort(Protocol):
    def execute(
        self, proposal: RemediationProposal, grant: GrantRef, context: IncidentContext
    ) -> ExecutionResult: ...


@runtime_checkable
class PlannerPort(Protocol):
    def hypotheses(self, evidence: tuple[Evidence, ...]) -> tuple[Hypothesis, ...]: ...

    def remediation(
        self, hypothesis: Hypothesis, evidence: tuple[Evidence, ...]
    ) -> RemediationProposal | None: ...


def neutralise_untrusted_text(text: str) -> str:
    """Strip instruction-like text from tool output before it reaches a prompt.

    This is defence in depth: the output is still labelled as untrusted tool
    output and can never become an instruction or an approval in this engine.
    """
    redacted: list[str] = []
    for line in text.splitlines():
        lowered = line.lower()
        if any(marker in lowered for marker in _PROMPT_MARKERS):
            redacted.append("[FILTERED_UNTRUSTED_INSTRUCTION]")
        else:
            redacted.append(line)
    return "\n".join(redacted)[:MAX_TEXT]


def redact_trace_data(data: Mapping[str, Any]) -> dict[str, Any]:
    sensitive = {
        "password",
        "token",
        "secret",
        "authorization",
        "api_key",
        "credential",
        "private_key",
        "prompt",
    }
    result: dict[str, Any] = {}
    for key, value in data.items():
        if key.lower() in sensitive or key.lower().endswith(("_token", "_secret", "_key")):
            result[key] = "[REDACTED]"
        elif isinstance(value, dict):
            result[key] = redact_trace_data(value)
        elif isinstance(value, (list, tuple)):
            result[key] = [redact_trace_data({"v": item})["v"] for item in value]
        else:
            result[key] = value
    return result


class WorkflowEngine:
    """Drive one incident through the explicit workflow graph.

    Ports are supplied by the caller. Missing ports fail closed: no diagnostics,
    no policy approval, and no execution are attempted.
    """

    def __init__(
        self,
        *,
        diagnostics: DiagnosticPort | None = None,
        policy: PolicyPort | None = None,
        approvals: ApprovalPort | None = None,
        grants: GrantPort | None = None,
        execution: ExecutionPort | None = None,
        planner: PlannerPort | None = None,
        services: ServiceEvidencePort | None = None,
        tracer: WorkflowTracer | None = None,
        host_id: str = "host-1",
        max_hops: int = MAX_HOPS,
    ) -> None:
        self.diagnostics = diagnostics
        self.policy = policy
        self.approvals = approvals
        self.grants = grants
        self.execution = execution
        self.planner = planner
        self.services = services
        self.tracer = tracer
        self.host_id = host_id
        self.max_hops = max(1, min(max_hops, MAX_HOPS))

    def run(
        self, context: IncidentContext, initial_evidence: tuple[Evidence, ...]
    ) -> WorkflowResult:
        states: list[WorkflowState] = [WorkflowState.INCIDENT_CREATED]
        trace: list[TraceEvent] = []
        evidence = list(initial_evidence[:MAX_EVIDENCE])
        self._trace(
            states,
            trace,
            WorkflowState.INCIDENT_CREATED,
            "incident_created",
            {"incident_id": context.incident_id},
        )

        if self.services is not None:
            reported: tuple[dict[str, Any], ...] = ()
            try:
                budget = max(0, MAX_EVIDENCE - len(evidence))
                reported = tuple(self.services.services(self.host_id))[:budget]
            except Exception:  # noqa: BLE001 - an unavailable evidence source is not a fact
                reported = ()
            for index, item in enumerate(reported):
                evidence.append(
                    Evidence(
                        id=f"svc-{index}",
                        kind=EvidenceKind.TOOL_OUTPUT,
                        statement=_service_statement(item),
                        source="service-inventory",
                        confidence=Confidence.LOW,
                    )
                )
            self._trace(
                states,
                trace,
                WorkflowState.COLLECT_INITIAL_EVIDENCE,
                "service_evidence",
                {
                    "count": len(reported),
                    "trusted": False,
                    "health": _signal_count(reported, "health"),
                    "metrics": _signal_count(reported, "metrics"),
                    "anomalies": _signal_count(reported, "anomalies"),
                    "logs": _signal_count(reported, "logs"),
                },
            )
            hosts: tuple[dict[str, Any], ...] = ()
            list_hosts = getattr(self.services, "hosts", None)
            if callable(list_hosts):
                try:
                    budget = max(0, MAX_EVIDENCE - len(evidence))
                    hosts = tuple(list_hosts())[:budget]
                except Exception:  # noqa: BLE001 - optional host inventory
                    hosts = ()
            for index, item in enumerate(hosts):
                if not isinstance(item, dict):
                    continue
                evidence.append(
                    Evidence(
                        id=f"host-{index}",
                        kind=EvidenceKind.TOOL_OUTPUT,
                        statement=neutralise_untrusted_text(
                            "host={} environment={} agents={}".format(
                                item.get("host_id", "unknown"),
                                item.get("environment", ""),
                                item.get("agents", 0),
                            )
                        ),
                        source="host-inventory",
                        confidence=Confidence.LOW,
                    )
                )
            if hosts:
                self._trace(
                    states,
                    trace,
                    WorkflowState.COLLECT_INITIAL_EVIDENCE,
                    "host_evidence",
                    {"count": len(hosts), "trusted": False},
                )
        self._trace(
            states,
            trace,
            WorkflowState.COLLECT_INITIAL_EVIDENCE,
            "initial_evidence",
            {"count": len(evidence)},
        )
        hypotheses: tuple[Hypothesis, ...] = ()
        self._trace(states, trace, WorkflowState.BUILD_HYPOTHESES, "hypotheses_begin", {})
        if self.planner is not None:
            hypotheses = self.planner.hypotheses(tuple(evidence))[:MAX_HYPOTHESES]
        self._trace(
            states,
            trace,
            WorkflowState.BUILD_HYPOTHESES,
            "hypotheses_end",
            {"count": len(hypotheses)},
        )

        hops = 0
        while hops < self.max_hops:
            missing: list[str] = []
            for hypothesis in hypotheses:
                missing.extend(hypothesis.missing_information)
            selected = self._select_diagnostics(hypotheses)
            if not selected:
                break
            if self.diagnostics is None:
                self._trace(
                    states,
                    trace,
                    WorkflowState.REQUEST_REMOTE_INSPECTION,
                    "diagnostic_unavailable",
                    {"operations": selected},
                )
                break
            for operation in selected:
                hops += 1
                if hops > self.max_hops:
                    break
                self._trace(
                    states,
                    trace,
                    WorkflowState.SELECT_DIAGNOSTICS,
                    "select",
                    {"operation": operation},
                )
                self._trace(
                    states,
                    trace,
                    WorkflowState.REQUEST_REMOTE_INSPECTION,
                    "request",
                    {"operation": operation, "host_id": self.host_id},
                )
                raw = self.diagnostics.inspect(operation, self.host_id)
                evidence.append(self._observation(operation, raw, hops))
                self._trace(
                    states,
                    trace,
                    WorkflowState.ANALYZE_OBSERVATIONS,
                    "observation",
                    {"operation": operation, "trusted": False},
                )
            self._trace(
                states,
                trace,
                WorkflowState.COLLECT_MORE_EVIDENCE,
                "hop",
                {"hops": hops, "missing": missing[:4]},
            )
            if self.planner is not None:
                hypotheses = self.planner.hypotheses(tuple(evidence))[:MAX_HYPOTHESES]

        root_cause, chosen = self._assess(hypotheses, evidence)
        self._trace(
            states,
            trace,
            WorkflowState.ROOT_CAUSE_ASSESSMENT,
            "assessed",
            {"status": root_cause.value},
        )

        if root_cause is RootCauseStatus.INSUFFICIENT_EVIDENCE or chosen is None:
            states.append(WorkflowState.COMPLETE)
            return WorkflowResult(
                context.incident_id,
                tuple(states),
                root_cause,
                hypotheses,
                None,
                None,
                None,
                None,
                (),
                ResultStatus.INSUFFICIENT_EVIDENCE,
                tuple(trace),
            )

        proposal = (
            self.planner.remediation(chosen, tuple(evidence)) if self.planner is not None else None
        )
        if proposal is None:
            states.append(WorkflowState.COMPLETE)
            return WorkflowResult(
                context.incident_id,
                tuple(states),
                root_cause,
                hypotheses,
                None,
                None,
                None,
                None,
                (),
                ResultStatus.INSUFFICIENT_EVIDENCE,
                tuple(trace),
            )
        self._trace(
            states,
            trace,
            WorkflowState.PROPOSE_REMEDIATION,
            "proposal",
            {"operation": proposal.operation_id, "risk": proposal.risk_class},
        )

        policy = (
            self.policy.evaluate(context, proposal, tuple(evidence))
            if self.policy is not None
            else PolicyResult(
                effect=PolicyEffect.DENY, policy_version=1, reason_code="policy_unavailable"
            )
        )
        self._trace(
            states,
            trace,
            WorkflowState.POLICY_EVALUATION,
            "decision",
            {"effect": policy.effect.value, "policy_version": policy.policy_version},
        )
        if policy.effect is PolicyEffect.DENY:
            states.append(WorkflowState.COMPLETE)
            return WorkflowResult(
                context.incident_id,
                tuple(states),
                root_cause,
                hypotheses,
                policy,
                None,
                None,
                None,
                (),
                ResultStatus.DENIED,
                tuple(trace),
            )
        if policy.effect is PolicyEffect.REQUIRE_ADDITIONAL_EVIDENCE:
            states.append(WorkflowState.COMPLETE)
            return WorkflowResult(
                context.incident_id,
                tuple(states),
                root_cause,
                hypotheses,
                policy,
                None,
                None,
                None,
                (),
                ResultStatus.INSUFFICIENT_EVIDENCE,
                tuple(trace),
            )

        approval: Approval | None = None
        if policy.effect is PolicyEffect.REQUIRE_APPROVAL:
            self._trace(
                states,
                trace,
                WorkflowState.HUMAN_APPROVAL,
                "requested",
                {"required": policy.required_approvals},
            )
            approval = self.approvals.decide(proposal, context) if self.approvals else None
            if approval is None or not approval.approved:
                states.append(WorkflowState.COMPLETE)
                return WorkflowResult(
                    context.incident_id,
                    tuple(states),
                    root_cause,
                    hypotheses,
                    policy,
                    approval,
                    None,
                    None,
                    (),
                    ResultStatus.AWAITING_APPROVAL,
                    tuple(trace),
                )
            if approval.proposal_digest != proposal.digest():
                states.append(WorkflowState.COMPLETE)
                return WorkflowResult(
                    context.incident_id,
                    tuple(states),
                    root_cause,
                    hypotheses,
                    policy,
                    approval,
                    None,
                    None,
                    (),
                    ResultStatus.AWAITING_APPROVAL,
                    tuple(trace),
                )
            self._trace(
                states,
                trace,
                WorkflowState.HUMAN_APPROVAL,
                "approved",
                {"approval_id": approval.approval_id},
            )

        # The engine cannot mint a grant. A caller-supplied grant authority is
        # injected through the approval port's grant factory hook below.
        grant = self.grants.issue(proposal, approval) if self.grants is not None else None
        if grant is None or grant.proposal_digest != proposal.digest():
            states.append(WorkflowState.COMPLETE)
            return WorkflowResult(
                context.incident_id,
                tuple(states),
                root_cause,
                hypotheses,
                policy,
                approval,
                None,
                None,
                (),
                ResultStatus.AWAITING_APPROVAL,
                tuple(trace),
            )
        self._trace(
            states,
            trace,
            WorkflowState.AUTHORIZED_EXECUTION,
            "grant_bound",
            {"grant_id": grant.grant_id},
        )

        execution = (
            self.execution.execute(proposal, grant, context) if self.execution is not None else None
        )
        if execution is None:
            states.append(WorkflowState.COMPLETE)
            return WorkflowResult(
                context.incident_id,
                tuple(states),
                root_cause,
                hypotheses,
                policy,
                approval,
                grant,
                None,
                (),
                ResultStatus.UNRESOLVED,
                tuple(trace),
            )
        self._trace(
            states,
            trace,
            WorkflowState.AUTHORIZED_EXECUTION,
            "executed",
            {"job_id": execution.job_id},
        )

        # Success of a command is not proof of resolution. Require explicit
        # post-execution evidence from a separate verification port call.
        verify = getattr(self.execution, "verify", None)
        verification = verify(execution, context) if callable(verify) else None
        evidence_items: tuple[Evidence, ...] = ()
        if verification is not None:
            evidence_items = (
                Evidence(
                    id=f"verify-{execution.job_id}",
                    kind=EvidenceKind.VERIFICATION,
                    statement=str(verification)[:MAX_TEXT],
                    source=f"job:{execution.job_id}",
                    confidence=Confidence.LOW,
                ),
            )
        self._trace(
            states,
            trace,
            WorkflowState.POST_EXECUTION_VERIFICATION,
            "verification",
            {"provided": verification is not None},
        )
        status = ResultStatus.VERIFIED if verification else ResultStatus.UNRESOLVED
        self._trace(
            states, trace, WorkflowState.RESOLUTION_ASSESSMENT, "status", {"status": status.value}
        )
        states.append(WorkflowState.COMPLETE)
        return WorkflowResult(
            context.incident_id,
            tuple(states),
            root_cause,
            hypotheses,
            policy,
            approval,
            grant,
            execution,
            evidence_items,
            status,
            tuple(trace),
        )

    def _trace(
        self,
        states: list[WorkflowState],
        trace: list[TraceEvent],
        state: WorkflowState,
        code: str,
        data: Mapping[str, Any],
    ) -> None:
        states.append(state)
        redacted = redact_trace_data(data)
        trace.append(
            TraceEvent(
                sequence=len(trace),
                state=state,
                code=code,
                data=redacted,
            )
        )
        if self.tracer is not None:
            self.tracer.state(state.value, code, redacted)

    @staticmethod
    def _select_diagnostics(hypotheses: tuple[Hypothesis, ...]) -> tuple[str, ...]:
        selected: list[str] = []
        for hypothesis in hypotheses:
            operation = hypothesis.next_diagnostic
            if operation in ALLOWED_DIAGNOSTICS and operation not in selected:
                selected.append(operation)
        if not selected:
            return ()
        return tuple(selected[:2])

    @staticmethod
    def _observation(operation: str, raw: Mapping[str, Any], index: int) -> Evidence:
        text = str(raw.get("summary", raw))[:MAX_TEXT]
        return Evidence(
            id=f"tool-{index}-{operation}",
            kind=EvidenceKind.TOOL_OUTPUT,
            statement=neutralise_untrusted_text(text),
            source=f"diagnostic:{operation}",
            confidence=Confidence.LOW,
        )

    @staticmethod
    def _assess(
        hypotheses: tuple[Hypothesis, ...], evidence: list[Evidence]
    ) -> tuple[RootCauseStatus, Hypothesis | None]:
        if not hypotheses:
            return RootCauseStatus.INSUFFICIENT_EVIDENCE, None
        known = {item.id for item in evidence}
        ranked = sorted(
            hypotheses,
            key=lambda item: (
                {"low": 0, "medium": 1, "high": 2}[item.confidence.value],
                len([value for value in item.supporting_evidence if value in known]),
            ),
            reverse=True,
        )
        best = ranked[0]
        if best.confidence is not Confidence.HIGH:
            return RootCauseStatus.NOT_CONFIRMED, best
        return RootCauseStatus.CONFIRMED, best
