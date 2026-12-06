"""Qdrant collection schema, payload indexes, and tenant filters."""

from __future__ import annotations

import logging
from typing import Any, cast

from qdrant_client import models

from ai_analyst.config import Settings
from ai_analyst.embeddings import EmbeddingProvider
from ai_analyst.errors import EmbeddingSchemaMismatch, RetrievalUnavailable

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
DENSE_VECTOR_NAME = "dense"
TEXT_FIELD = "content"


def tenant_filter(tenant_id: str, *, current_only: bool = True) -> models.Filter:
    """Build the filter used by both dense and BM25 retrieval branches."""

    must: list[models.Condition] = [
        models.FieldCondition(key="tenant_id", match=models.MatchValue(value=tenant_id))
    ]
    if current_only:
        must.append(models.FieldCondition(key="is_current", match=models.MatchValue(value=True)))
    return models.Filter(must=must)


def runbook_filter(tenant_id: str, runbook_id: str) -> models.Filter:
    return models.Filter(
        must=[
            models.FieldCondition(key="tenant_id", match=models.MatchValue(value=tenant_id)),
            models.FieldCondition(key="runbook_id", match=models.MatchValue(value=runbook_id)),
        ]
    )


def _vector_params(info: models.CollectionInfo) -> models.VectorParams:
    vectors = info.config.params.vectors
    if isinstance(vectors, dict):
        dense = vectors.get(DENSE_VECTOR_NAME)
        if dense is None:
            raise EmbeddingSchemaMismatch(f"collection has no named vector {DENSE_VECTOR_NAME!r}")
        return dense
    # A single unnamed vector is not the schema this service writes.
    raise EmbeddingSchemaMismatch(
        f"collection must use a named vector {DENSE_VECTOR_NAME!r}, not an unnamed vector"
    )


def _distance_name(distance: models.Distance | str) -> str:
    value = getattr(distance, "value", distance)
    return str(value).lower()


def verify_collection_info(
    info: models.CollectionInfo,
    *,
    embedding: EmbeddingProvider,
    collection_name: str,
) -> None:
    vector = _vector_params(info)
    if vector.size != embedding.dimension:
        raise EmbeddingSchemaMismatch(
            f"collection {collection_name!r} vector dimension {vector.size} does not match "
            f"embedding model {embedding.model_id!r} dimension {embedding.dimension}"
        )
    if _distance_name(vector.distance) != "cosine":
        raise EmbeddingSchemaMismatch(
            f"collection {collection_name!r} must use cosine distance, got {vector.distance}"
        )
    metadata = info.config.metadata or {}
    stored_model = metadata.get("embedding_model")
    stored_dimension = metadata.get("embedding_dimension")
    if stored_model != embedding.model_id or stored_dimension != embedding.dimension:
        raise EmbeddingSchemaMismatch(
            f"collection {collection_name!r} embedding metadata "
            f"{stored_model!r}/{stored_dimension!r} does not match configured "
            f"{embedding.model_id!r}/{embedding.dimension!r}"
        )
    # A semantic model and the deterministic hash adapter are never mixed in
    # one collection, even if they happen to share a name and dimension.
    stored_semantic = metadata.get("embedding_semantic")
    if stored_semantic is not None and bool(stored_semantic) != embedding.semantic:
        raise EmbeddingSchemaMismatch(
            f"collection {collection_name!r} stores "
            f"{'semantic' if stored_semantic else 'hash'} embeddings but "
            f"{'semantic' if embedding.semantic else 'hash'} embeddings are configured"
        )


def _index_type(info: models.CollectionInfo, field_name: str) -> str | None:
    index = info.payload_schema.get(field_name)
    if index is None:
        return None
    return str(getattr(index.data_type, "value", index.data_type))


def _has_bm25_scoring(info: models.CollectionInfo) -> bool:
    index = info.payload_schema.get(TEXT_FIELD)
    if index is None:
        return False
    params = index.params
    scoring = (
        params.get("scoring") if isinstance(params, dict) else getattr(params, "scoring", None)
    )
    if scoring is None:
        return False
    scoring_type = (
        scoring.get("type") if isinstance(scoring, dict) else getattr(scoring, "type", None)
    )
    return str(getattr(scoring_type, "value", scoring_type)).lower() == "bm25"


async def _ensure_payload_index(
    client: Any,
    collection_name: str,
    field_name: str,
    schema: models.PayloadSchemaType,
    info: models.CollectionInfo,
) -> None:
    existing = _index_type(info, field_name)
    if existing is None:
        await client.create_payload_index(
            collection_name=collection_name,
            field_name=field_name,
            field_schema=schema,
            wait=True,
        )
        return
    if existing != str(schema.value):
        raise EmbeddingSchemaMismatch(
            f"payload index {field_name!r} has type {existing!r}, expected {schema.value!r}"
        )


async def ensure_collection(
    client: Any,
    settings: Settings,
    embedding: EmbeddingProvider,
) -> models.CollectionInfo:
    """Create/validate the collection and required indexes.

    Ingestion calls this. Query startup calls :func:`verify_collection` instead,
    so a read-only process does not mutate the collection.
    """

    name = settings.qdrant_collection
    metadata = {
        "schema_version": SCHEMA_VERSION,
        **embedding.identity(),
        "chunking_version": "headings-v1",
    }
    if not await client.collection_exists(name):
        await client.create_collection(
            collection_name=name,
            vectors_config={
                DENSE_VECTOR_NAME: models.VectorParams(
                    size=embedding.dimension,
                    distance=models.Distance.COSINE,
                )
            },
            metadata=metadata,
            on_disk_payload=True,
        )
        logger.info(
            "qdrant collection created",
            extra={"event": "qdrant_collection_created", "collection": name},
        )

    info = await client.get_collection(name)
    verify_collection_info(info, embedding=embedding, collection_name=name)

    for field_name, schema in (
        ("tenant_id", models.PayloadSchemaType.KEYWORD),
        ("runbook_id", models.PayloadSchemaType.KEYWORD),
        ("content_hash", models.PayloadSchemaType.KEYWORD),
        ("runbook_content_hash", models.PayloadSchemaType.KEYWORD),
        ("chunking_version", models.PayloadSchemaType.KEYWORD),
        ("embedding_model", models.PayloadSchemaType.KEYWORD),
        ("is_current", models.PayloadSchemaType.BOOL),
        ("version", models.PayloadSchemaType.INTEGER),
    ):
        await _ensure_payload_index(client, name, field_name, schema, info)

    if not _has_bm25_scoring(info):
        if TEXT_FIELD in info.payload_schema:
            # A text index without BM25 scoring cannot serve the required
            # ranked branch. Rebuild only the index; points are untouched.
            await client.delete_payload_index(
                collection_name=name,
                field_name=TEXT_FIELD,
                wait=True,
            )
        await client.create_payload_index(
            collection_name=name,
            field_name=TEXT_FIELD,
            field_schema=models.TextIndexParams(
                type=models.TextIndexType.TEXT,
                tokenizer=models.TokenizerType.WORD,
                lowercase=True,
                min_token_len=2,
                max_token_len=40,
                scoring=models.TextScoringParams(type=models.TextScoringType.BM25),
            ),
            wait=True,
        )

    return cast(models.CollectionInfo, await client.get_collection(name))


async def verify_collection(
    client: Any,
    settings: Settings,
    embedding: EmbeddingProvider,
) -> None:
    name = settings.qdrant_collection
    try:
        exists = await client.collection_exists(name)
    except Exception as exc:  # noqa: BLE001 - converted to a safe domain error
        raise RetrievalUnavailable("Qdrant is unavailable.") from exc
    if not exists:
        raise RetrievalUnavailable(f"Qdrant collection {name!r} does not exist.")
    try:
        info = await client.get_collection(name)
    except Exception as exc:  # noqa: BLE001
        raise RetrievalUnavailable("Qdrant collection metadata is unavailable.") from exc
    verify_collection_info(info, embedding=embedding, collection_name=name)
    if not _has_bm25_scoring(info):
        raise RetrievalUnavailable(
            f"Qdrant collection {name!r} has no BM25-scored text index on {TEXT_FIELD!r}."
        )
