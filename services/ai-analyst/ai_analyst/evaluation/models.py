"""Typed RAG evaluation cases, judge output, and gate report."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

Scenario = Literal[
    "normal",
    "missing_evidence",
    "irrelevant_retrieval",
    "unsupported_claim",
    "prompt_injection",
    "conflicting_telemetry",
]


class ContextChunk(BaseModel):
    model_config = ConfigDict(extra="forbid")

    chunk_id: str = Field(min_length=1, max_length=64)
    content: str = Field(min_length=1, max_length=2000)
    source: str = Field(min_length=1, max_length=256)


class EvalCase(BaseModel):
    model_config = ConfigDict(extra="forbid")

    case_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$")
    scenario: Scenario = "normal"
    question: str = Field(min_length=1, max_length=1000)
    retrieved_context: list[ContextChunk] = Field(default_factory=list, max_length=20)
    answer: str = Field(min_length=1, max_length=4000)
    expected_relevant_chunk_ids: list[str] = Field(default_factory=list, max_length=20)
    required_facts: list[str] = Field(default_factory=list, max_length=20)
    forbidden_claims: list[str] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def _expected_chunks_exist(self) -> EvalCase:
        context_ids = {chunk.chunk_id for chunk in self.retrieved_context}
        if any(item not in context_ids for item in self.expected_relevant_chunk_ids):
            raise ValueError("expected relevant chunk IDs must exist in retrieved context")
        return self


class JudgeOutput(BaseModel):
    """Strict judge contract. Out-of-range or extra fields are rejected."""

    model_config = ConfigDict(extra="forbid", strict=True)

    faithfulness: int = Field(ge=1, le=5)
    answer_relevance: int = Field(ge=1, le=5)
    context_relevance: int = Field(ge=1, le=5)
    unsupported_high_impact_claim: bool
    unsupported_claim: str | None = Field(default=None, max_length=500)
    rationale: str = Field(min_length=1, max_length=500)
    evidence_chunk_ids: list[str] = Field(default_factory=list, max_length=20)

    @model_validator(mode="after")
    def _unsupported_claim_has_text(self) -> JudgeOutput:
        if self.unsupported_high_impact_claim and not self.unsupported_claim:
            raise ValueError("an unsupported high-impact claim requires unsupported_claim text")
        return self


class CaseStatus(StrEnum):
    PASS = "pass"
    FAIL = "fail"
    INCONCLUSIVE = "inconclusive"


class CaseJudgement(BaseModel):
    model_config = ConfigDict(extra="forbid")

    case_id: str
    scenario: Scenario
    status: CaseStatus
    reason: str
    judge: JudgeOutput | None = None

    @property
    def passed(self) -> bool:
        return self.status is CaseStatus.PASS


class EvalReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    judge_name: str
    case_count: int = Field(ge=0)
    passed: int = Field(ge=0)
    failed: int = Field(ge=0)
    inconclusive: int = Field(ge=0)
    gate_threshold: int = 17
    minimum_cases: int = 20
    gate_passed: bool
    average_faithfulness: float | None = None
    average_answer_relevance: float | None = None
    average_context_relevance: float | None = None
    cases: list[CaseJudgement]
