"""Pydantic request contract and small internal data objects."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

if TYPE_CHECKING:
    from ai_analyst.providers.base import ProviderStream
    from ai_analyst.quota import QuotaReservation


class IncidentAnalysisRequest(BaseModel):
    """Public JSON request for ``POST /v1/incidents/analyze``.

    JSON uses snake_case. ``tenant_id`` is deliberately absent: tenant identity
    comes only from the authenticated bearer-token context. ``extra="forbid"``
    makes a body-level tenant override fail validation instead of being ignored.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    incident_id: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")
    title: str = Field(min_length=1, max_length=200)
    summary: str = Field(min_length=1, max_length=4000)
    severity: Literal["low", "medium", "high", "critical"] = "high"
    service: str = Field(min_length=1, max_length=100)
    event_type: str = Field(min_length=1, max_length=100)
    window_start: datetime | None = None
    window_end: datetime | None = None
    signals: list[Annotated[str, StringConstraints(min_length=1, max_length=500)]] = Field(
        default_factory=list, max_length=20
    )
    question: str = Field(
        default="What is the most likely cause, and what is the next safe diagnostic step?",
        min_length=1,
        max_length=1000,
    )
    max_output_tokens: int | None = Field(default=None, ge=1, le=2048)

    @field_validator("window_start", "window_end")
    @classmethod
    def _require_timezone(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("window timestamps must include a timezone")
        return value

    @model_validator(mode="after")
    def _window_order(self) -> IncidentAnalysisRequest:
        if self.window_start and self.window_end and self.window_end < self.window_start:
            raise ValueError("window_end must not precede window_start")
        return self


@dataclass(frozen=True, slots=True)
class AuthContext:
    tenant_id: str
    subject: str = "local-bearer"


@dataclass(frozen=True, slots=True)
class SourceRef:
    source_id: str
    runbook_id: str
    chunk_id: str
    version: int
    title: str
    section: str
    source_uri: str
    content: str
    score: float | None = None

    def metadata(self) -> dict[str, object]:
        return {
            "source_id": self.source_id,
            "runbook_id": self.runbook_id,
            "chunk_id": self.chunk_id,
            "version": self.version,
            "title": self.title,
            "section": self.section,
            "source_uri": self.source_uri,
        }


@dataclass(frozen=True, slots=True)
class RetrievalOutcome:
    sources: tuple[SourceRef, ...]
    mode: Literal[
        "hybrid",
        "hybrid_client_rrf",
        "dense_only",
        "bm25_only",
        "insufficient_evidence",
    ]
    degraded: bool
    branch_status: dict[str, str] = field(default_factory=dict)
    candidates_considered: int = 0

    @property
    def empty(self) -> bool:
        return not self.sources


@dataclass(frozen=True, slots=True)
class ContextBundle:
    messages: tuple[dict[str, str], ...]
    sources: tuple[SourceRef, ...]
    estimated_prompt_tokens: int
    truncated: bool
    insufficient: bool


class UsageStatus(StrEnum):
    ACTUAL = "actual"
    ESTIMATED = "estimated"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class ProviderUsage:
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None


@dataclass(frozen=True, slots=True)
class UsageRecord:
    input_tokens: int | None
    output_tokens: int | None
    total_tokens: int | None
    status: UsageStatus
    source: str
    cost_usd: float | None = None
    cost_status: str = "not_configured"
    price_version: str | None = None
    price_effective_date: str | None = None

    def as_event_data(self, request_id: str | None = None) -> dict[str, object]:
        data: dict[str, object] = {
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "status": self.status.value,
            "source": self.source,
            "cost_usd": self.cost_usd,
            "cost_status": self.cost_status,
            "price_version": self.price_version,
            "price_effective_date": self.price_effective_date,
        }
        if request_id is not None:
            data["request_id"] = request_id
        return data


@dataclass(frozen=True, slots=True)
class SSEEvent:
    event: str
    data: dict[str, object]


@dataclass(slots=True)
class PreparedAnalysis:
    request_id: str
    request: IncidentAnalysisRequest
    auth: AuthContext
    retrieval: RetrievalOutcome
    context: ContextBundle
    provider_stream: ProviderStream | None
    provider_slot: object | None
    quota_reservation: QuotaReservation | None
    insufficient: bool
    started_at: float
    max_output_tokens: int
