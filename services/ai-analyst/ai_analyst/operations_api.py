"""Fixture-backed operations investigation endpoint.

This wires the explicit workflow engine into the FastAPI service with
deterministic fixture ports. It is a local demonstration contract: no hosted
LLM, no live MCP gateway, and no real signing authority. A deployment replaces
the fixture ports with the Rust control API client and an authenticated
approval service.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from ai_analyst.models import AuthContext
from ai_analyst.tracing import WorkflowTracer
from ai_analyst.workflow import (
    ALLOWED_DIAGNOSTICS,
    Approval,
    Confidence,
    Evidence,
    EvidenceKind,
    ExecutionResult,
    GrantRef,
    Hypothesis,
    IncidentContext,
    PolicyEffect,
    PolicyResult,
    RemediationProposal,
    WorkflowEngine,
)

MAX_EVIDENCE_INPUT = 10
MAX_DIAGNOSTICS = 4


class EvidenceInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    statement: str = Field(min_length=1, max_length=1_000)
    source: str = Field(default="incident", min_length=1, max_length=128)
    confidence: Literal["low", "medium", "high"] = "medium"


class ServiceInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    service_id: str = Field(min_length=1, max_length=128)
    state: str = Field(default="unknown", max_length=64)
    instances: int = Field(default=0, ge=0, le=1_000)
    rss_kib: int = Field(default=0, ge=0)
    note: str = Field(default="", max_length=500)


class ApprovalInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    approver: str = Field(min_length=1, max_length=128)
    approved: bool = True
    reason: str = Field(default="", max_length=500)


class InvestigationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    incident_id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
    summary: str = Field(min_length=1, max_length=2_000)
    evidence: list[EvidenceInput] = Field(default_factory=list, max_length=MAX_EVIDENCE_INPUT)
    diagnostics: list[str] = Field(default_factory=list, max_length=MAX_DIAGNOSTICS)
    diagnostic_note: str = Field(default="fixture observation", max_length=1_000)
    proposed_operation: str | None = Field(default=None, max_length=128)
    playbook_version: int = Field(default=1, ge=1, le=100_000)
    risk_class: Literal["R0", "R1", "R2", "R3", "R4"] = "R3"
    approval: ApprovalInput | None = None
    services: list[ServiceInput] = Field(default_factory=list, max_length=32)
    verify: bool = True

    @model_validator(mode="after")
    def _bounded_diagnostics(self) -> InvestigationRequest:
        for operation in self.diagnostics:
            if operation not in ALLOWED_DIAGNOSTICS:
                raise ValueError(f"diagnostic `{operation}` is not allowlisted")
        if len(set(self.diagnostics)) != len(self.diagnostics):
            raise ValueError("diagnostics must not repeat")
        return self


class _RequestPlanner:
    def __init__(self, request: InvestigationRequest) -> None:
        self._request = request

    def hypotheses(self, evidence: tuple[Evidence, ...]) -> tuple[Hypothesis, ...]:
        known = any(item.kind in (EvidenceKind.FACT, EvidenceKind.TOOL_OUTPUT) for item in evidence)
        return (
            Hypothesis(
                id="h1",
                description="a resource became saturated on the target host",
                supporting_evidence=[
                    item.id for item in evidence if item.kind is EvidenceKind.FACT
                ],
                confidence=Confidence.HIGH if known else Confidence.LOW,
                missing_information=[] if known else ["host resource observation"],
                next_diagnostic=(
                    self._request.diagnostics[0] if self._request.diagnostics else None
                ),
            ),
        )

    def remediation(
        self, hypothesis: Hypothesis, evidence: tuple[Evidence, ...]
    ) -> RemediationProposal | None:
        operation = self._request.proposed_operation
        if operation is None:
            return None
        return RemediationProposal(
            operation_id=operation,
            parameters={},
            playbook_version=self._request.playbook_version,
            risk_class=self._request.risk_class,
            rationale="fixture proposal derived from the leading hypothesis",
            verification_steps=["compare the post-execution observation"],
        )


class _FixtureDiagnostics:
    def __init__(self, note: str) -> None:
        self._note = note

    def inspect(self, operation_id: str, host_id: str) -> dict[str, object]:
        return {"summary": f"{operation_id} on {host_id}: {self._note}"}


class _RiskPolicy:
    def __init__(self, request: InvestigationRequest) -> None:
        self._request = request

    def evaluate(
        self,
        context: IncidentContext,
        proposal: RemediationProposal,
        evidence: tuple[Evidence, ...],
    ) -> PolicyResult:
        risk = self._request.risk_class
        if risk == "R4":
            return PolicyResult(
                effect=PolicyEffect.DENY,
                policy_version=3,
                reason_code="high_risk_denied",
            )
        if risk == "R0":
            return PolicyResult(
                effect=PolicyEffect.ALLOW, policy_version=3, reason_code="read_only"
            )
        facts = [item for item in evidence if item.kind is EvidenceKind.FACT]
        if risk in ("R1", "R2") and len(facts) < 2:
            return PolicyResult(
                effect=PolicyEffect.REQUIRE_ADDITIONAL_EVIDENCE,
                policy_version=3,
                reason_code="more_evidence_required",
            )
        return PolicyResult(
            effect=PolicyEffect.REQUIRE_APPROVAL,
            policy_version=3,
            reason_code="sensitive_operation",
            required_approvals=1,
        )


class _FixtureApprovals:
    """Approval plus opaque grant reference. It holds no signing key."""

    def __init__(self, request: InvestigationRequest, context: IncidentContext) -> None:
        self._request = request
        self._context = context
        self._digest: str | None = None

    def decide(self, proposal: RemediationProposal, context: IncidentContext) -> Approval | None:
        approval = self._request.approval
        if approval is None or approval.approver == context.proposer:
            return None
        self._digest = proposal.digest()
        return Approval(
            approval_id="appr-fixture-1",
            proposal_digest=self._digest,
            approver=approval.approver,
            proposer=context.proposer,
            approved=approval.approved,
            reason=approval.reason,
        )

    def issue(self, proposal: RemediationProposal, approval: Approval | None) -> GrantRef | None:
        if approval is None or not approval.approved:
            return None
        return GrantRef(
            grant_id="grant-fixture-1",
            proposal_digest=proposal.digest(),
            approval_id=approval.approval_id,
        )


class _FixtureServices:
    def __init__(self, services: list[ServiceInput]) -> None:
        self._services = services

    def services(self, host_id: str) -> tuple[dict[str, object], ...]:
        return tuple(
            {
                "service_id": item.service_id,
                "state": item.state,
                "instances": item.instances,
                "rss_kib": item.rss_kib,
                "note": item.note,
            }
            for item in self._services
        )

    def hosts(self) -> tuple[dict[str, object], ...]:
        return ()


class _FixtureExecution:
    def __init__(self, verify: bool) -> None:
        self._verify = verify

    def execute(
        self, proposal: RemediationProposal, grant: GrantRef, context: IncidentContext
    ) -> ExecutionResult:
        return ExecutionResult(
            job_id="job-fixture-1",
            outcome="ok",
            observed_effect=f"fixture execution of {proposal.operation_id}",
        )

    def verify(self, execution: ExecutionResult, context: IncidentContext) -> str | None:
        return "fixture verification: resource level returned to baseline" if self._verify else None


def run_investigation(
    auth: AuthContext,
    request: InvestigationRequest,
    tracer: WorkflowTracer | None = None,
    service_evidence: Any | None = None,
) -> dict[str, object]:
    """Run the workflow with fixture ports and return a bounded JSON summary."""

    context = IncidentContext(
        incident_id=request.incident_id,
        tenant_id=auth.tenant_id,
        proposer=f"ai-analyst:{auth.subject}",
        summary=request.summary,
    )
    evidence = tuple(
        Evidence(
            id=f"e{index}",
            kind=EvidenceKind.FACT,
            statement=item.statement,
            source=item.source,
            confidence=Confidence(item.confidence),
        )
        for index, item in enumerate(request.evidence)
    )
    engine = WorkflowEngine(
        diagnostics=_FixtureDiagnostics(request.diagnostic_note),
        policy=_RiskPolicy(request),
        approvals=(approvals := _FixtureApprovals(request, context)),
        grants=approvals,
        execution=_FixtureExecution(request.verify),
        planner=_RequestPlanner(request),
        services=(
            service_evidence
            if service_evidence is not None
            else (_FixtureServices(request.services) if request.services else None)
        ),
        tracer=tracer,
    )
    result = engine.run(context, evidence)
    trace_context = tracer.root if tracer is not None else None
    return {
        "incident_id": result.incident_id,
        "tenant_id": auth.tenant_id,
        "status": result.status.value,
        "root_cause": result.root_cause.value,
        "summary": result.summary(),
        "hypotheses": [hypothesis.model_dump(mode="json") for hypothesis in result.hypotheses],
        "verification": [item.model_dump(mode="json") for item in result.verification_evidence],
        "trace": [event.model_dump(mode="json") for event in result.trace],
        # The caller's W3C context is reused when supplied, so one trace spans
        # the Java facade, this workflow and (when exported) the MCP calls.
        "trace_id": trace_context.trace_id if trace_context is not None else None,
        "traceparent": trace_context.traceparent() if trace_context is not None else None,
        "fixture_ports": True,
        "states": [state.value for state in result.states],
    }
