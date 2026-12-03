"""Dense + BM25 retrieval, RRF fusion, tenant filtering, and grouping."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import Any

from qdrant_client import models

from ai_analyst.config import Settings
from ai_analyst.embeddings import EmbeddingProvider
from ai_analyst.errors import EmbeddingSchemaMismatch, RetrievalUnavailable
from ai_analyst.models import RetrievalOutcome, SourceRef
from ai_analyst.qdrant_schema import (
    DENSE_VECTOR_NAME,
    TEXT_FIELD,
    tenant_filter,
    verify_collection,
)
from ai_analyst.telemetry import tenant_hash

logger = logging.getLogger(__name__)

PAYLOAD_FIELDS = [
    "tenant_id",
    "runbook_id",
    "chunk_id",
    "version",
    "title",
    "section",
    "source_uri",
    "content",
    "content_hash",
    "runbook_content_hash",
    "chunking_version",
    "embedding_model",
    "embedding_dimension",
    "is_current",
]


def _point_key(point: models.ScoredPoint) -> str:
    return str(point.id)


def rrf_fuse(
    branch_results: Sequence[Sequence[models.ScoredPoint]],
    *,
    k: int = 60,
) -> list[models.ScoredPoint]:
    """Fuse ranked branch results using reciprocal rank positions only.

    Raw dense/BM25 scores are intentionally ignored. Ties are resolved by the
    first branch/rank in which a point appeared, then by point id, so ordering
    is deterministic.
    """

    if k < 1:
        raise ValueError("RRF k must be >= 1")
    scores: dict[str, float] = {}
    first_seen: dict[str, int] = {}
    points: dict[str, models.ScoredPoint] = {}
    sequence = 0
    for branch in branch_results:
        for rank, point in enumerate(branch, start=1):
            key = _point_key(point)
            scores[key] = scores.get(key, 0.0) + 1.0 / (k + rank)
            if key not in points:
                points[key] = point
                first_seen[key] = sequence
            sequence += 1
    ordered = sorted(scores, key=lambda key: (-scores[key], first_seen[key], key))
    return [points[key].model_copy(update={"score": scores[key]}) for key in ordered]


def _payload_string(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    return value if isinstance(value, str) and value else None


def select_distinct_runbooks(
    points: Sequence[models.ScoredPoint],
    *,
    tenant_id: str,
    top_k: int,
    embedding: EmbeddingProvider,
) -> tuple[tuple[SourceRef, ...], int]:
    """Return the top distinct runbooks in fused order.

    Tenant and current-version checks are repeated here as defense in depth.
    A point from another tenant is skipped and logged; it is never returned.
    """

    if top_k < 1:
        raise ValueError("top_k must be >= 1")
    ordered = sorted(
        points,
        key=lambda point: (-float(point.score if point.score is not None else 0.0), str(point.id)),
    )
    selected: list[SourceRef] = []
    seen_runbooks: set[str] = set()
    considered = 0
    for point in ordered:
        considered += 1
        payload = point.payload or {}
        if not isinstance(payload, dict):
            continue
        payload_tenant = _payload_string(payload, "tenant_id")
        if payload_tenant != tenant_id:
            logger.warning(
                "retrieved point failed tenant defense-in-depth check",
                extra={
                    "event": "retrieval_tenant_mismatch",
                    "tenant_hash": tenant_hash(tenant_id),
                    "point_tenant_hash": tenant_hash(payload_tenant or "unknown"),
                },
            )
            continue
        if payload.get("is_current") is not True:
            continue
        model = _payload_string(payload, "embedding_model")
        dimension = payload.get("embedding_dimension")
        if model != embedding.model_id or dimension != embedding.dimension:
            raise EmbeddingSchemaMismatch(
                "retrieved chunk embedding metadata does not match the configured model/dimension"
            )
        runbook_id = _payload_string(payload, "runbook_id")
        if runbook_id is None or runbook_id in seen_runbooks:
            continue
        chunk_id = _payload_string(payload, "chunk_id")
        title = _payload_string(payload, "title")
        section = _payload_string(payload, "section")
        source_uri = _payload_string(payload, "source_uri")
        content = _payload_string(payload, "content")
        version = payload.get("version")
        if (
            chunk_id is None
            or title is None
            or section is None
            or source_uri is None
            or content is None
            or not isinstance(version, int)
        ):
            continue
        seen_runbooks.add(runbook_id)
        selected.append(
            SourceRef(
                source_id=f"S{len(selected) + 1}",
                runbook_id=runbook_id,
                chunk_id=chunk_id,
                version=version,
                title=title,
                section=section,
                source_uri=source_uri,
                content=content,
                score=float(point.score),
            )
        )
        if len(selected) >= top_k:
            break
    return tuple(selected), considered


class RunbookRetriever:
    """Qdrant-backed hybrid retriever for one configured collection."""

    def __init__(
        self,
        client: Any,
        embedding: EmbeddingProvider,
        settings: Settings,
    ) -> None:
        self._client = client
        self._embedding = embedding
        self._settings = settings
        self._schema_verified = False
        self._schema_lock = asyncio.Lock()

    async def ready(self) -> bool:
        try:
            await self._ensure_schema()
            return True
        except Exception:  # noqa: BLE001 - readiness reports false, route maps failure
            return False

    async def _ensure_schema(self) -> None:
        if self._schema_verified:
            return
        async with self._schema_lock:
            if self._schema_verified:
                return
            await verify_collection(self._client, self._settings, self._embedding)
            self._schema_verified = True

    async def retrieve(self, tenant_id: str, query_text: str) -> RetrievalOutcome:
        await self._ensure_schema()
        dense_vector = await self._embedding.embed_query(query_text)
        query_filter = tenant_filter(tenant_id)
        candidate_limit = self._settings.retrieval_candidate_limit

        dense_prefetch = models.Prefetch(
            query=dense_vector,
            using=DENSE_VECTOR_NAME,
            limit=candidate_limit,
            filter=query_filter,
        )
        bm25_prefetch = models.Prefetch(
            query=models.TextQuery(
                text=models.TextQueryInput(
                    query=query_text,
                    scoring=models.Bm25Scoring(
                        bm25=models.Bm25Params(k=1.2, b=0.75),
                    ),
                )
            ),
            using=TEXT_FIELD,
            limit=candidate_limit,
            filter=query_filter,
        )

        try:
            response = await self._client.query_points(
                collection_name=self._settings.qdrant_collection,
                prefetch=[dense_prefetch, bm25_prefetch],
                query=models.RrfQuery(rrf=models.Rrf(k=self._settings.retrieval_rrf_k)),
                query_filter=query_filter,
                limit=candidate_limit,
                with_payload=PAYLOAD_FIELDS,
                with_vectors=False,
            )
            points = list(response.points)
            mode = "hybrid"
            degraded = False
            branch_status = {"dense": "ok", "bm25": "ok"}
        except Exception as hybrid_error:  # noqa: BLE001 - explicit degraded policy below
            logger.warning(
                "hybrid retrieval query failed",
                extra={
                    "event": "retrieval_hybrid_failed",
                    "tenant_hash": tenant_hash(tenant_id),
                    "error_type": type(hybrid_error).__name__,
                    "degraded_mode": self._settings.retrieval_degraded_mode,
                },
            )
            if self._settings.retrieval_degraded_mode == "fail":
                raise RetrievalUnavailable("Hybrid retrieval is unavailable.") from hybrid_error
            dense_result, bm25_result = await asyncio.gather(
                self._dense_query(query_filter, dense_vector, candidate_limit),
                self._bm25_query(query_filter, query_text, candidate_limit),
                return_exceptions=True,
            )
            dense_ok = not isinstance(dense_result, BaseException)
            bm25_ok = not isinstance(bm25_result, BaseException)
            branch_status = {
                "dense": "ok" if dense_ok else "unavailable",
                "bm25": "ok" if bm25_ok else "unavailable",
            }
            if dense_ok and bm25_ok:
                points = rrf_fuse(
                    [
                        list(dense_result),  # type: ignore[arg-type]
                        list(bm25_result),  # type: ignore[arg-type]
                    ],
                    k=self._settings.retrieval_rrf_k,
                )
                mode = "hybrid_client_rrf"
                degraded = True
            elif dense_ok:
                points = list(dense_result)  # type: ignore[arg-type]
                mode = "dense_only"
                degraded = True
            elif bm25_ok:
                points = list(bm25_result)  # type: ignore[arg-type]
                mode = "bm25_only"
                degraded = True
            else:
                logger.error(
                    "both retrieval branches are unavailable",
                    extra={
                        "event": "retrieval_unavailable",
                        "tenant_hash": tenant_hash(tenant_id),
                        "dense_error": type(dense_result).__name__,
                        "bm25_error": type(bm25_result).__name__,
                    },
                )
                raise RetrievalUnavailable(
                    "Both retrieval branches are unavailable."
                ) from hybrid_error

        sources, considered = select_distinct_runbooks(
            points,
            tenant_id=tenant_id,
            top_k=self._settings.retrieval_top_k,
            embedding=self._embedding,
        )
        if not sources:
            mode = "insufficient_evidence"
        logger.info(
            "retrieval completed",
            extra={
                "event": "retrieval_completed",
                "tenant_hash": tenant_hash(tenant_id),
                "retrieval_mode": mode,
                "degraded": degraded,
                "branch_dense": branch_status["dense"],
                "branch_bm25": branch_status["bm25"],
                "source_ids": [source.source_id for source in sources],
                "runbook_ids": [source.runbook_id for source in sources],
                "candidates_considered": considered,
            },
        )
        return RetrievalOutcome(
            sources=sources,
            mode=mode,  # type: ignore[arg-type]
            degraded=degraded,
            branch_status=branch_status,
            candidates_considered=considered,
        )

    async def _dense_query(
        self,
        query_filter: models.Filter,
        dense_vector: list[float],
        limit: int,
    ) -> list[models.ScoredPoint]:
        response = await self._client.query_points(
            collection_name=self._settings.qdrant_collection,
            query=dense_vector,
            using=DENSE_VECTOR_NAME,
            query_filter=query_filter,
            limit=limit,
            with_payload=PAYLOAD_FIELDS,
            with_vectors=False,
        )
        return list(response.points)

    async def _bm25_query(
        self,
        query_filter: models.Filter,
        query_text: str,
        limit: int,
    ) -> list[models.ScoredPoint]:
        response = await self._client.query_points(
            collection_name=self._settings.qdrant_collection,
            query=models.TextQuery(
                text=models.TextQueryInput(
                    query=query_text,
                    scoring=models.Bm25Scoring(
                        bm25=models.Bm25Params(k=1.2, b=0.75),
                    ),
                )
            ),
            using=TEXT_FIELD,
            query_filter=query_filter,
            limit=limit,
            with_payload=PAYLOAD_FIELDS,
            with_vectors=False,
        )
        return list(response.points)
