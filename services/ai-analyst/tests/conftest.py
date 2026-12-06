"""Shared offline fixtures for the AI analyst test suite."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

import pytest
from fastapi.testclient import TestClient
from qdrant_client import models

from ai_analyst.config import Settings
from ai_analyst.errors import ProviderError
from ai_analyst.factory import create_app
from ai_analyst.models import RetrievalOutcome, SourceRef
from ai_analyst.providers.base import (
    LLMRequest,
    ProviderEvent,
    StreamDone,
    TokenDelta,
)
from ai_analyst.quota import QuotaManager

AUTH_TOKEN = "test-token-0123456789abcdef"
TENANT = "tenant-alpha"


@pytest.fixture()
def settings() -> Settings:
    return Settings(
        auth_token=AUTH_TOKEN,
        auth_tenant=TENANT,
        llm_provider="mock",
        llm_model="mock-grounded-v1",
        embedding_provider="hash",
        embedding_model="local-hash-v1",
        embedding_dimension=64,
        qdrant_collection="test_runbook_chunks",
        max_total_tokens=1024,
        max_context_tokens=800,
        max_output_tokens=64,
        prompt_overhead_tokens=80,
        retrieval_candidate_limit=10,
        retrieval_top_k=3,
        provider_max_concurrency=2,
        provider_queue_wait_seconds=1.0,
        request_timeout_seconds=5.0,
        chunk_max_chars=400,
        chunk_overlap_chars=50,
    )


@pytest.fixture()
def auth_headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {AUTH_TOKEN}"}


def source(
    *,
    source_id: str = "S1",
    runbook_id: str = "rb-payment-auth-001",
    chunk_id: str = "chunk-1",
    version: int = 1,
    title: str = "Payment authorization failure response",
    section: str = "Symptoms",
    content: str = "Check the payment provider health and authorization error ratio.",
    score: float = 0.03,
) -> SourceRef:
    return SourceRef(
        source_id=source_id,
        runbook_id=runbook_id,
        chunk_id=chunk_id,
        version=version,
        title=title,
        section=section,
        source_uri="file:///runbooks/payment.md",
        content=content,
        score=score,
    )


def outcome(
    sources: list[SourceRef] | None = None,
    *,
    mode: str = "hybrid",
    degraded: bool = False,
    branch_status: dict[str, str] | None = None,
) -> RetrievalOutcome:
    selected = tuple(sources if sources is not None else [source()])
    return RetrievalOutcome(
        sources=selected,
        mode=mode,  # type: ignore[arg-type]
        degraded=degraded,
        branch_status=branch_status or {"dense": "ok", "bm25": "ok"},
        candidates_considered=len(selected),
    )


@dataclass
class FakeRetriever:
    result: RetrievalOutcome = field(default_factory=outcome)
    error: Exception | None = None
    ready_result: bool = True
    calls: list[tuple[str, str]] = field(default_factory=list)

    async def retrieve(self, tenant_id: str, query_text: str) -> RetrievalOutcome:
        self.calls.append((tenant_id, query_text))
        if self.error is not None:
            raise self.error
        return self.result

    async def ready(self) -> bool:
        return self.ready_result


class FakeStream:
    def __init__(
        self,
        events: list[ProviderEvent],
        *,
        error_after: int | None = None,
    ) -> None:
        self._events = events
        self._error_after = error_after
        self.closed = False
        self.iterated = 0

    async def events(self) -> AsyncIterator[ProviderEvent]:
        try:
            for index, event in enumerate(self._events):
                if self._error_after is not None and index >= self._error_after:
                    raise ProviderError("test_after_headers")
                self.iterated += 1
                yield event
            if self._error_after is not None and len(self._events) >= self._error_after:
                raise ProviderError("test_after_headers")
        finally:
            self.closed = True

    async def aclose(self) -> None:
        self.closed = True


@dataclass
class FakeProvider:
    stream: FakeStream | None = None
    start_error: Exception | None = None
    provider_name: str = "mock"
    model_id: str = "mock-grounded-v1"
    calls: list[LLMRequest] = field(default_factory=list)
    closed: bool = False

    async def start_stream(self, request: LLMRequest) -> FakeStream:
        self.calls.append(request)
        if self.start_error is not None:
            raise self.start_error
        if self.stream is None:
            self.stream = FakeStream(
                [
                    TokenDelta("Grounded "),
                    TokenDelta("answer [S1]."),
                    StreamDone("stop"),
                ]
            )
        return self.stream

    async def aclose(self) -> None:
        self.closed = True


@pytest.fixture()
def fake_retriever() -> FakeRetriever:
    return FakeRetriever()


@pytest.fixture()
def fake_provider() -> FakeProvider:
    return FakeProvider()


@pytest.fixture()
def app_bundle(settings: Settings, fake_retriever: FakeRetriever, fake_provider: FakeProvider):
    app = create_app(
        settings,
        provider=fake_provider,
        retriever=fake_retriever,  # type: ignore[arg-type]
        quota=QuotaManager(None),
    )
    with TestClient(app) as client:
        yield client, fake_retriever, fake_provider, app


def parse_sse(body: str) -> list[tuple[str, dict[str, Any]]]:
    events: list[tuple[str, dict[str, Any]]] = []
    for block in body.strip().split("\n\n"):
        if not block.strip():
            continue
        event_name = ""
        data_lines: list[str] = []
        for line in block.splitlines():
            if line.startswith("event:"):
                event_name = line[len("event:") :].strip()
            elif line.startswith("data:"):
                data_lines.append(line[len("data:") :].strip())
        if event_name:
            events.append((event_name, json.loads("\n".join(data_lines))))
    return events


def scored_point(
    *,
    point_id: str,
    runbook_id: str = "rb-payment-auth-001",
    chunk_id: str = "chunk-1",
    tenant_id: str = TENANT,
    version: int = 1,
    title: str = "Payment authorization failure response",
    section: str = "Symptoms",
    content: str = "Payment authorization failures and provider timeouts.",
    model: str = "local-hash-v1",
    dimension: int = 64,
    is_current: bool = True,
    score: float = 1.0,
) -> models.ScoredPoint:
    return models.ScoredPoint(
        id=point_id,
        version=0,
        score=score,
        payload={
            "tenant_id": tenant_id,
            "runbook_id": runbook_id,
            "chunk_id": chunk_id,
            "version": version,
            "title": title,
            "section": section,
            "source_uri": "file:///runbooks/test.md",
            "content": content,
            "content_hash": "hash",
            "runbook_content_hash": "runbook-hash",
            "chunking_version": "headings-v1",
            "embedding_model": model,
            "embedding_dimension": dimension,
            "is_current": is_current,
        },
    )


def collection_info(
    *,
    dimension: int = 64,
    distance: models.Distance = models.Distance.COSINE,
    model: str = "local-hash-v1",
    metadata_dimension: int | None = None,
    include_text_scoring: bool = True,
    semantic: bool = False,
) -> models.CollectionInfo:
    payload_schema: dict[str, models.PayloadIndexInfo] = {}
    if include_text_scoring:
        payload_schema["content"] = models.PayloadIndexInfo(
            data_type=models.PayloadSchemaType.TEXT,
            params=models.TextIndexParams(
                type=models.TextIndexType.TEXT,
                scoring=models.TextScoringParams(type=models.TextScoringType.BM25),
            ),
            points=1,
        )
    config = models.CollectionConfig.model_construct(
        params=models.CollectionParams.model_construct(
            vectors={
                "dense": models.VectorParams(size=dimension, distance=distance),
            }
        ),
        metadata={
            "embedding_model": model,
            "embedding_dimension": metadata_dimension
            if metadata_dimension is not None
            else dimension,
            "embedding_semantic": semantic,
        },
    )
    return models.CollectionInfo.model_construct(
        status=models.CollectionStatus.GREEN,
        optimizer_status=models.OptimizersStatusOneOf.OK,
        segments_count=1,
        config=config,
        payload_schema=payload_schema,
    )
