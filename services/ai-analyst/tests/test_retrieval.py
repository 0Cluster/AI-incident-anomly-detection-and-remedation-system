from dataclasses import dataclass
from typing import Any

import pytest
from qdrant_client import models

from ai_analyst.config import Settings
from ai_analyst.embeddings import HashEmbeddingProvider
from ai_analyst.errors import EmbeddingSchemaMismatch, RetrievalUnavailable
from ai_analyst.qdrant_schema import verify_collection_info
from ai_analyst.retrieval import RunbookRetriever, rrf_fuse, select_distinct_runbooks
from tests.conftest import collection_info, scored_point


@dataclass
class FakeQueryResponse:
    points: list[models.ScoredPoint]


class FakeQdrant:
    def __init__(
        self,
        *,
        info: models.CollectionInfo | None = None,
        hybrid_points: list[models.ScoredPoint] | None = None,
        dense_points: list[models.ScoredPoint] | None = None,
        bm25_points: list[models.ScoredPoint] | None = None,
        fail_hybrid: bool = False,
        fail_dense: bool = False,
        fail_bm25: bool = False,
    ) -> None:
        self.info = info or collection_info()
        self.hybrid_points = hybrid_points or []
        self.dense_points = dense_points or []
        self.bm25_points = bm25_points or []
        self.fail_hybrid = fail_hybrid
        self.fail_dense = fail_dense
        self.fail_bm25 = fail_bm25
        self.calls: list[dict[str, Any]] = []

    async def collection_exists(self, name: str) -> bool:
        return True

    async def get_collection(self, name: str) -> models.CollectionInfo:
        return self.info

    async def query_points(self, **kwargs: Any) -> FakeQueryResponse:
        self.calls.append(kwargs)
        if kwargs.get("prefetch") is not None:
            if self.fail_hybrid:
                raise RuntimeError("hybrid failed")
            return FakeQueryResponse(points=self.hybrid_points)
        query = kwargs.get("query")
        if isinstance(query, list):
            if self.fail_dense:
                raise RuntimeError("dense failed")
            return FakeQueryResponse(points=self.dense_points)
        if isinstance(query, models.TextQuery):
            if self.fail_bm25:
                raise RuntimeError("bm25 failed")
            return FakeQueryResponse(points=self.bm25_points)
        raise AssertionError(f"unexpected query: {query!r}")


def make_retriever(client: FakeQdrant, settings: Settings) -> RunbookRetriever:
    embedding = HashEmbeddingProvider(dimension=settings.embedding_dimension)
    return RunbookRetriever(client, embedding, settings)


def _filter_values(condition: models.Filter) -> set[str]:
    values: set[str] = set()
    for item in condition.must or []:
        match = getattr(item, "match", None)
        if match is not None:
            values.add(str(match.value))
    return values


@pytest.mark.asyncio
async def test_hybrid_query_uses_two_prefetch_branches_with_tenant_filters(
    settings: Settings,
) -> None:
    points = [
        scored_point(point_id="a1", runbook_id="A", chunk_id="a1"),
        scored_point(point_id="a2", runbook_id="A", chunk_id="a2"),
        scored_point(point_id="b1", runbook_id="B", chunk_id="b1"),
        scored_point(point_id="c1", runbook_id="C", chunk_id="c1"),
    ]
    client = FakeQdrant(hybrid_points=points)
    retriever = make_retriever(client, settings)
    result = await retriever.retrieve("tenant-alpha", "payment authorization failure")
    assert result.mode == "hybrid"
    assert result.degraded is False
    assert [source.runbook_id for source in result.sources] == ["A", "B", "C"]
    assert [source.source_id for source in result.sources] == ["S1", "S2", "S3"]

    hybrid_call = client.calls[0]
    assert len(hybrid_call["prefetch"]) == 2
    for prefetch in hybrid_call["prefetch"]:
        assert _filter_values(prefetch.filter) == {"tenant-alpha", "True"}
    assert _filter_values(hybrid_call["query_filter"]) == {"tenant-alpha", "True"}
    assert isinstance(hybrid_call["query"], models.RrfQuery)
    assert hybrid_call["query"].rrf.k == settings.retrieval_rrf_k


@pytest.mark.asyncio
async def test_degraded_dense_only_is_explicit(settings: Settings) -> None:
    client = FakeQdrant(
        fail_hybrid=True,
        fail_bm25=True,
        dense_points=[scored_point(point_id="a1", runbook_id="A")],
    )
    result = await make_retriever(client, settings).retrieve(
        "tenant-alpha", "payment authorization failure"
    )
    assert result.mode == "dense_only"
    assert result.degraded is True
    assert result.branch_status == {"dense": "ok", "bm25": "unavailable"}


@pytest.mark.asyncio
async def test_degraded_bm25_only_is_explicit(settings: Settings) -> None:
    client = FakeQdrant(
        fail_hybrid=True,
        fail_dense=True,
        bm25_points=[scored_point(point_id="b1", runbook_id="B")],
    )
    result = await make_retriever(client, settings).retrieve(
        "tenant-alpha", "payment authorization failure"
    )
    assert result.mode == "bm25_only"
    assert result.degraded is True
    assert result.branch_status == {"dense": "unavailable", "bm25": "ok"}


@pytest.mark.asyncio
async def test_both_branches_failing_raises_retrieval_unavailable(settings: Settings) -> None:
    client = FakeQdrant(fail_hybrid=True, fail_dense=True, fail_bm25=True)
    with pytest.raises(RetrievalUnavailable):
        await make_retriever(client, settings).retrieve("tenant-alpha", "query")


@pytest.mark.asyncio
async def test_hybrid_fallback_uses_client_side_rrf(settings: Settings) -> None:
    client = FakeQdrant(
        fail_hybrid=True,
        dense_points=[
            scored_point(point_id="a1", runbook_id="A"),
            scored_point(point_id="b1", runbook_id="B"),
        ],
        bm25_points=[
            scored_point(point_id="b1", runbook_id="B"),
            scored_point(point_id="c1", runbook_id="C"),
        ],
    )
    result = await make_retriever(client, settings).retrieve("tenant-alpha", "query")
    assert result.mode == "hybrid_client_rrf"
    assert result.degraded is True
    assert [source.runbook_id for source in result.sources] == ["B", "A", "C"]


@pytest.mark.asyncio
async def test_empty_retrieval_is_insufficient_evidence(settings: Settings) -> None:
    result = await make_retriever(FakeQdrant(), settings).retrieve("tenant-alpha", "query")
    assert result.mode == "insufficient_evidence"
    assert result.sources == ()


@pytest.mark.asyncio
async def test_collection_without_bm25_index_is_not_ready(settings: Settings) -> None:
    client = FakeQdrant(info=collection_info(include_text_scoring=False))
    with pytest.raises(RetrievalUnavailable):
        await make_retriever(client, settings).retrieve("tenant-alpha", "query")


@pytest.mark.asyncio
async def test_other_tenant_points_are_never_returned(settings: Settings) -> None:
    client = FakeQdrant(
        hybrid_points=[
            scored_point(point_id="beta", runbook_id="beta-runbook", tenant_id="tenant-beta")
        ]
    )
    result = await make_retriever(client, settings).retrieve("tenant-alpha", "query")
    assert result.sources == ()


def test_rrf_uses_ranks_not_raw_scores() -> None:
    dense = [
        scored_point(point_id="a", runbook_id="A", score=1_000_000.0),
        scored_point(point_id="b", runbook_id="B", score=1.0),
    ]
    bm25 = [
        scored_point(point_id="b", runbook_id="B", score=500_000.0),
        scored_point(point_id="a", runbook_id="A", score=1.0),
    ]
    fused = rrf_fuse([dense, bm25], k=60)
    assert [point.id for point in fused] == ["a", "b"]
    assert fused[0].score == pytest.approx(1 / 61 + 1 / 62)
    assert fused[1].score == pytest.approx(1 / 62 + 1 / 61)


def test_select_distinct_runbooks_rejects_model_mismatch(settings: Settings) -> None:
    embedding = HashEmbeddingProvider(dimension=settings.embedding_dimension)
    with pytest.raises(EmbeddingSchemaMismatch):
        select_distinct_runbooks(
            [scored_point(point_id="a", runbook_id="A", model="other-model")],
            tenant_id="tenant-alpha",
            top_k=3,
            embedding=embedding,
        )


def test_verify_collection_info_rejects_dimension_and_model_mismatch(
    settings: Settings,
) -> None:
    embedding = HashEmbeddingProvider(dimension=settings.embedding_dimension)
    with pytest.raises(EmbeddingSchemaMismatch):
        verify_collection_info(
            collection_info(dimension=32),
            embedding=embedding,
            collection_name="test",
        )
    with pytest.raises(EmbeddingSchemaMismatch):
        verify_collection_info(
            collection_info(metadata_dimension=32),
            embedding=embedding,
            collection_name="test",
        )
    with pytest.raises(EmbeddingSchemaMismatch):
        verify_collection_info(
            collection_info(distance=models.Distance.EUCLID),
            embedding=embedding,
            collection_name="test",
        )
    # A semantic collection is never silently reused by the hash adapter.
    with pytest.raises(EmbeddingSchemaMismatch, match="semantic"):
        verify_collection_info(
            collection_info(semantic=True),
            embedding=embedding,
            collection_name="test",
        )
    # Legacy metadata without the flag remains readable.
    info = collection_info()
    info.config.metadata.pop("embedding_semantic", None)
    verify_collection_info(info, embedding=embedding, collection_name="test")
