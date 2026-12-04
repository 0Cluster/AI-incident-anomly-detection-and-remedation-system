"""Strict contracts for the bounded ReAct investigator."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Confidence = Literal["low", "medium", "high"]
RootCauseStatus = Literal["confirmed", "not_confirmed", "unknown"]


class ToolSpec(BaseModel):
    """A tool description discovered from the MCP server."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_.:-]+$")
    description: str = Field(min_length=1, max_length=2000)
    input_schema: dict[str, Any]


class ReportFinding(BaseModel):
    model_config = ConfigDict(extra="forbid")

    statement: str = Field(min_length=1, max_length=500)
    evidence_ids: list[str] = Field(default_factory=list, max_length=10)
    confidence: Confidence = "low"

    @model_validator(mode="after")
    def _bounded_ids(self) -> ReportFinding:
        if any(not item or len(item) > 32 for item in self.evidence_ids):
            raise ValueError("evidence IDs must be short non-empty strings")
        return self


class ReportEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    evidence_id: str = Field(min_length=1, max_length=32)
    kind: Literal["runbook", "tool"]
    label: str = Field(min_length=1, max_length=256)
    source: str = Field(min_length=1, max_length=256)
    source_timestamp: datetime | None = None


class InvestigationReport(BaseModel):
    """Final answer. Runtime-owned evidence references are added after parsing."""

    model_config = ConfigDict(extra="forbid")

    summary: str = Field(min_length=1, max_length=2000)
    root_cause_status: RootCauseStatus = "not_confirmed"
    findings: list[ReportFinding] = Field(default_factory=list, max_length=20)
    evidence: list[ReportEvidence] = Field(default_factory=list, max_length=30)
    uncertainty: list[str] = Field(default_factory=list, max_length=10)
    suggested_next_checks: list[str] = Field(default_factory=list, max_length=10)

    @model_validator(mode="after")
    def _bounded_report_text(self) -> InvestigationReport:
        if any(not item or len(item) > 500 for item in self.uncertainty):
            raise ValueError("uncertainty entries must be 1-500 characters")
        if any(not item or len(item) > 500 for item in self.suggested_next_checks):
            raise ValueError("next-check entries must be 1-500 characters")
        return self


class PlannerAction(BaseModel):
    """Exactly one planner decision: a tool call or a final report."""

    model_config = ConfigDict(extra="forbid")

    thought: str = Field(default="", max_length=1000)
    tool: str | None = Field(default=None, max_length=128)
    arguments: dict[str, Any] | None = None
    report: InvestigationReport | None = None

    @model_validator(mode="after")
    def _one_decision(self) -> PlannerAction:
        has_tool = self.tool is not None
        has_report = self.report is not None
        if has_tool == has_report:
            raise ValueError("planner action must contain exactly one of tool or report")
        if has_tool and self.arguments is None:
            raise ValueError("tool actions require an arguments object")
        if has_report and self.arguments is not None:
            raise ValueError("final actions must not include tool arguments")
        return self


class ObservationStatus(StrEnum):
    OK = "ok"
    INVALID_ARGUMENTS = "invalid_arguments"
    UNKNOWN_TOOL = "unknown_tool"
    DUPLICATE_CALL = "duplicate_call"
    TOOL_TIMEOUT = "tool_timeout"
    TOOL_ERROR = "tool_error"
    TOOL_UNAVAILABLE = "tool_unavailable"
    HOP_BUDGET_EXHAUSTED = "hop_budget_exhausted"
    DEADLINE_EXCEEDED = "deadline_exceeded"


class ToolObservation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    evidence_id: str | None = None
    tool: str = Field(min_length=1, max_length=128)
    status: ObservationStatus
    message: str = Field(default="", max_length=500)
    arguments: dict[str, Any] = Field(default_factory=dict)
    payload: Any | None = None
    preview: str = Field(default="", max_length=16_000)
    truncated: bool = False
    latency_ms: int = Field(default=0, ge=0)
    source_timestamp: datetime | None = None


class InvestigationStatus(StrEnum):
    COMPLETED = "completed"
    INCOMPLETE = "incomplete"
    TIMEOUT = "timeout"
    PLANNER_ERROR = "planner_error"
    TOOLBOX_ERROR = "toolbox_error"


class InvestigationRun(BaseModel):
    model_config = ConfigDict(extra="forbid")

    run_id: str
    status: InvestigationStatus
    report: InvestigationReport
    observations: list[ToolObservation]
    hops_attempted: int = Field(ge=0, le=5)
    tool_calls_dispatched: int = Field(ge=0, le=5)
    deadline_seconds: float
    duration_ms: int = Field(ge=0)
    timed_out: bool = False
    prompt_truncated: bool = False
    context_source_ids: list[str] = Field(default_factory=list)
    discovered_tools: list[str] = Field(default_factory=list)
    retrieval_mode: str | None = None
    retrieval_degraded: bool = False
    limitations: list[str] = Field(default_factory=list)
