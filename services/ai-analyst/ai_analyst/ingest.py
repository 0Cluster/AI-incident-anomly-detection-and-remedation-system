"""Runbook ingestion and version-replacement semantics.

Collection replacement is a two-phase, idempotent operation:

1. Upsert the new deterministic chunks as inactive.
2. Deactivate every chunk for the runbook.
3. Activate only the new chunk IDs.
4. Delete old chunks that are not part of the new version.

A failure before step 3 leaves the old chunks current (or all chunks inactive
if step 3 itself fails); a failure after step 3 leaves old chunks inactive, so
queries cannot mix stale and current content. Re-running the same ingestion
repairs an interrupted cleanup. Concurrent writers for the same runbook are not
supported; this is a single-writer CLI.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from qdrant_client import AsyncQdrantClient, models

from ai_analyst.chunking import (
    CHUNKING_VERSION,
    RunbookInput,
    build_chunks,
    load_corpus,
)
from ai_analyst.config import Settings
from ai_analyst.embeddings import EmbeddingProvider, build_embedding_provider
from ai_analyst.errors import AiAnalystError, RunbookVersionConflict
from ai_analyst.qdrant_schema import (
    DENSE_VECTOR_NAME,
    ensure_collection,
    runbook_filter,
)
from ai_analyst.telemetry import configure_logging, tenant_hash

logger = logging.getLogger(__name__)

MAX_SCROLL_POINTS = 1000


@dataclass(frozen=True, slots=True)
class IngestResult:
    tenant_id: str
    runbook_id: str
    version: int
    chunks: int
    action: str
    stale_deleted: int
    cleanup_pending: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


async def _scroll_runbook_points(
    client: Any,
    collection_name: str,
    tenant_id: str,
    runbook_id: str,
) -> list[models.Record]:
    records: list[models.Record] = []
    offset: int | str | None = None
    while True:
        batch, next_offset = await client.scroll(
            collection_name=collection_name,
            scroll_filter=runbook_filter(tenant_id, runbook_id),
            limit=256,
            offset=offset,
            with_payload=True,
            with_vectors=False,
        )
        records.extend(batch)
        if len(records) > MAX_SCROLL_POINTS:
            raise RunbookVersionConflict(
                f"runbook {runbook_id!r} has more than {MAX_SCROLL_POINTS} chunks; "
                "manual cleanup is required"
            )
        if next_offset is None:
            break
        offset = next_offset
    return records


def _payload(record: models.Record) -> dict[str, Any]:
    return record.payload if isinstance(record.payload, dict) else {}


def _new_point_ids(chunks: list[Any]) -> set[str]:
    return {chunk.chunk_id for chunk in chunks}


def _validate_existing_version(
    records: list[models.Record],
    runbook: RunbookInput,
    runbook_content_hash: str,
) -> None:
    versions: list[int] = []
    for record in records:
        version = _payload(record).get("version")
        if isinstance(version, int):
            versions.append(version)
    if versions and max(versions) > runbook.version:
        raise RunbookVersionConflict(
            f"runbook {runbook.runbook_id!r} already has version {max(versions)}; "
            f"refusing to replace it with older version {runbook.version}"
        )
    same_version_hashes = {
        payload.get("runbook_content_hash")
        for record in records
        if (payload := _payload(record)).get("version") == runbook.version
    }
    if same_version_hashes and same_version_hashes != {runbook_content_hash}:
        raise RunbookVersionConflict(
            f"runbook {runbook.runbook_id!r} version {runbook.version} already exists "
            "with different content; increment the version"
        )


def _id_filter(tenant_id: str, runbook_id: str, ids: set[str]) -> models.Filter:
    return models.Filter(
        must=[
            models.FieldCondition(key="tenant_id", match=models.MatchValue(value=tenant_id)),
            models.FieldCondition(key="runbook_id", match=models.MatchValue(value=runbook_id)),
            models.HasIdCondition(has_id=sorted(ids)),
        ]
    )


async def replace_runbook(
    client: Any,
    collection_name: str,
    runbook: RunbookInput,
    embedding: EmbeddingProvider,
    *,
    max_chars: int,
    overlap_chars: int,
) -> IngestResult:
    chunks = build_chunks(
        runbook,
        max_chars=max_chars,
        overlap_chars=overlap_chars,
        chunking_version=CHUNKING_VERSION,
    )
    runbook_content_hash = chunks[0].runbook_content_hash
    new_ids = _new_point_ids(chunks)
    existing = await _scroll_runbook_points(
        client,
        collection_name,
        runbook.tenant_id,
        runbook.runbook_id,
    )
    _validate_existing_version(existing, runbook, runbook_content_hash)
    existing_ids = {str(record.id) for record in existing}
    existing_versions: set[int] = set()
    for record in existing:
        version = _payload(record).get("version")
        if isinstance(version, int):
            existing_versions.add(version)

    # Replaying the same version and content is a no-op except for repairing
    # an interrupted cleanup or a previous activation failure.
    if runbook.version in existing_versions and existing_ids == new_ids:
        await client.set_payload(
            collection_name=collection_name,
            payload={"is_current": True},
            points=models.FilterSelector(
                filter=_id_filter(runbook.tenant_id, runbook.runbook_id, new_ids)
            ),
            wait=True,
        )
        cleanup_pending = await _delete_stale(client, collection_name, runbook, new_ids)
        stale_deleted = 0 if cleanup_pending else len(existing_ids - new_ids)
        return IngestResult(
            tenant_id=runbook.tenant_id,
            runbook_id=runbook.runbook_id,
            version=runbook.version,
            chunks=len(chunks),
            action="unchanged",
            stale_deleted=stale_deleted,
            cleanup_pending=cleanup_pending,
        )

    vectors = await embedding.embed_documents([chunk.content for chunk in chunks])
    points = [
        models.PointStruct(
            id=chunk.chunk_id,
            vector={DENSE_VECTOR_NAME: vector},
            payload={
                **chunk.payload(embedding.model_id, embedding.dimension),
                "is_current": False,
            },
        )
        for chunk, vector in zip(chunks, vectors, strict=True)
    ]

    # Phase 1: new chunks are present but not query-visible.
    await client.upsert(
        collection_name=collection_name,
        points=points,
        wait=True,
    )
    # Phase 2: deactivate all chunks for this runbook, then activate only new IDs.
    await client.set_payload(
        collection_name=collection_name,
        payload={"is_current": False},
        points=models.FilterSelector(filter=runbook_filter(runbook.tenant_id, runbook.runbook_id)),
        wait=True,
    )
    await client.set_payload(
        collection_name=collection_name,
        payload={"is_current": True},
        points=models.FilterSelector(
            filter=_id_filter(runbook.tenant_id, runbook.runbook_id, new_ids)
        ),
        wait=True,
    )
    cleanup_pending = await _delete_stale(client, collection_name, runbook, new_ids)
    stale_deleted = 0 if cleanup_pending else len(existing_ids - new_ids)
    return IngestResult(
        tenant_id=runbook.tenant_id,
        runbook_id=runbook.runbook_id,
        version=runbook.version,
        chunks=len(chunks),
        action="replaced" if existing else "created",
        stale_deleted=stale_deleted,
        cleanup_pending=cleanup_pending,
    )


async def _delete_stale(
    client: Any,
    collection_name: str,
    runbook: RunbookInput,
    new_ids: set[str],
) -> bool:
    delete_filter = models.Filter(
        must=[
            models.FieldCondition(
                key="tenant_id", match=models.MatchValue(value=runbook.tenant_id)
            ),
            models.FieldCondition(
                key="runbook_id", match=models.MatchValue(value=runbook.runbook_id)
            ),
        ],
        must_not=[models.HasIdCondition(has_id=sorted(new_ids))],
    )
    try:
        await client.delete(
            collection_name=collection_name,
            points_selector=models.FilterSelector(filter=delete_filter),
            wait=True,
        )
    except Exception:  # noqa: BLE001 - old points are inactive, so query safety holds
        logger.exception(
            "stale runbook cleanup failed",
            extra={
                "event": "runbook_cleanup_failed",
                "tenant_hash": tenant_hash(runbook.tenant_id),
                "runbook_id": runbook.runbook_id,
                "version": runbook.version,
            },
        )
        return True
    return False


def _build_client(settings: Settings) -> AsyncQdrantClient:
    return AsyncQdrantClient(
        url=settings.qdrant_url,
        api_key=settings.qdrant_api_key.get_secret_value() if settings.qdrant_api_key else None,
        timeout=int(settings.qdrant_timeout_seconds),
    )


async def ingest_corpus(
    *,
    corpus_path: Path,
    settings: Settings,
    tenant: str | None = None,
) -> dict[str, Any]:
    runbooks = load_corpus(corpus_path)
    if tenant is not None:
        runbooks = [runbook for runbook in runbooks if runbook.tenant_id == tenant]
    if not runbooks:
        raise ValueError("no runbooks matched the ingestion filter")
    embedding = build_embedding_provider(settings)
    client = _build_client(settings)
    try:
        await ensure_collection(client, settings, embedding)
        results: list[IngestResult] = []
        for runbook in sorted(runbooks, key=lambda item: (item.tenant_id, item.runbook_id)):
            result = await replace_runbook(
                client,
                settings.qdrant_collection,
                runbook,
                embedding,
                max_chars=settings.chunk_max_chars,
                overlap_chars=settings.chunk_overlap_chars,
            )
            results.append(result)
            logger.info(
                "runbook ingested",
                extra={
                    "event": "runbook_ingested",
                    "tenant_hash": tenant_hash(result.tenant_id),
                    "runbook_id": result.runbook_id,
                    "version": result.version,
                    "chunks": result.chunks,
                    "action": result.action,
                    "stale_deleted": result.stale_deleted,
                    "cleanup_pending": result.cleanup_pending,
                },
            )
        return {
            "collection": settings.qdrant_collection,
            "embedding_model": embedding.model_id,
            "embedding_semantic": embedding.semantic,
            "embedding_dimension": embedding.dimension,
            "chunking_version": CHUNKING_VERSION,
            "runbooks": [result.as_dict() for result in results],
        }
    finally:
        await embedding.aclose()
        await client.close()


def _dry_run(
    corpus_path: Path,
    tenant: str | None,
    max_chars: int,
    overlap_chars: int,
) -> dict[str, Any]:
    runbooks = load_corpus(corpus_path)
    if tenant is not None:
        runbooks = [runbook for runbook in runbooks if runbook.tenant_id == tenant]
    summary = []
    for runbook in sorted(runbooks, key=lambda item: (item.tenant_id, item.runbook_id)):
        chunks = build_chunks(
            runbook,
            max_chars=max_chars,
            overlap_chars=overlap_chars,
            chunking_version=CHUNKING_VERSION,
        )
        summary.append(
            {
                "tenant_id": runbook.tenant_id,
                "runbook_id": runbook.runbook_id,
                "version": runbook.version,
                "chunks": len(chunks),
                "sections": [chunk.section for chunk in chunks],
                "max_chunk_chars": max(len(chunk.content) for chunk in chunks),
            }
        )
    return {"dry_run": True, "chunking_version": CHUNKING_VERSION, "runbooks": summary}


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest the local runbook corpus into Qdrant")
    default_corpus = Path(__file__).resolve().parent.parent / "data" / "runbooks" / "corpus.json"
    parser.add_argument("--corpus", type=Path, default=default_corpus)
    parser.add_argument("--tenant", default=None, help="ingest only this tenant")
    parser.add_argument(
        "--dry-run", action="store_true", help="print chunking summary without Qdrant"
    )
    parser.add_argument(
        "--max-chars",
        type=int,
        default=None,
        help="override AI_ANALYST_CHUNK_MAX_CHARS for this run",
    )
    parser.add_argument(
        "--overlap",
        type=int,
        default=None,
        help="override AI_ANALYST_CHUNK_OVERLAP_CHARS for this run",
    )
    args = parser.parse_args()

    settings = Settings()
    updates: dict[str, int] = {}
    if args.max_chars is not None:
        updates["chunk_max_chars"] = args.max_chars
    if args.overlap is not None:
        updates["chunk_overlap_chars"] = args.overlap
    if updates:
        settings = settings.model_copy(update=updates)

    if args.dry_run:
        print(
            json.dumps(
                _dry_run(
                    args.corpus,
                    args.tenant,
                    settings.chunk_max_chars,
                    settings.chunk_overlap_chars,
                ),
                indent=2,
            )
        )
        return

    configure_logging(settings.log_level)
    try:
        summary = asyncio.run(
            ingest_corpus(corpus_path=args.corpus, settings=settings, tenant=args.tenant)
        )
    except AiAnalystError as exc:
        print(json.dumps({"error": exc.category, "message": str(exc)}))
        raise SystemExit(1) from exc
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
