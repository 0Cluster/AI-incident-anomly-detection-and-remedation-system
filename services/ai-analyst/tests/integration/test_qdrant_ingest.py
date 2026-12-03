from __future__ import annotations

import uuid

import pytest
from qdrant_client import AsyncQdrantClient

from ai_analyst.chunking import RunbookInput
from ai_analyst.config import Settings
from ai_analyst.embeddings import HashEmbeddingProvider
from ai_analyst.errors import EmbeddingSchemaMismatch, RunbookVersionConflict
from ai_analyst.ingest import replace_runbook
from ai_analyst.qdrant_schema import ensure_collection
from ai_analyst.retrieval import RunbookRetriever

pytestmark = pytest.mark.integration


def runbook(
    *,
    tenant: str = "tenant-alpha",
    runbook_id: str = "rb-payment-auth-001",
    version: int = 1,
    content: str | None = None,
) -> RunbookInput:
    return RunbookInput(
        tenant_id=tenant,
        runbook_id=runbook_id,
        version=version,
        title="Payment authorization failure response",
        source_uri=f"file:///runbooks/{runbook_id}.md",
        content=content
        or """# Payment authorization failure response

## Symptoms
Checkout requests fail with payment authorization errors and provider timeouts.

## Immediate checks
Confirm the provider health page and compare the error ratio with the previous window.

## Mitigation
Enable the idempotency-safe retry queue only after confirming the provider timeout.
""",
    )


async def _client_or_skip() -> AsyncQdrantClient:
    client = AsyncQdrantClient(url="http://127.0.0.1:6333", timeout=10)
    try:
        await client.get_collections()
    except Exception as exc:  # noqa: BLE001
        await client.close()
        pytest.skip(f"Qdrant is not available at 127.0.0.1:6333: {exc}")
    return client


@pytest.mark.asyncio
async def test_ingestion_is_idempotent_and_version_replacement_removes_old_chunks(
    settings: Settings,
) -> None:
    client = await _client_or_skip()
    collection = f"test_ai_{uuid.uuid4().hex}"
    configured = settings.model_copy(update={"qdrant_collection": collection})
    embedding = HashEmbeddingProvider(dimension=configured.embedding_dimension)
    try:
        await ensure_collection(client, configured, embedding)
        first = await replace_runbook(
            client,
            collection,
            runbook(version=1),
            embedding,
            max_chars=configured.chunk_max_chars,
            overlap_chars=configured.chunk_overlap_chars,
        )
        assert first.action == "created"
        assert first.chunks > 0
        assert (await client.count(collection, exact=True)).count == first.chunks

        replay = await replace_runbook(
            client,
            collection,
            runbook(version=1),
            embedding,
            max_chars=configured.chunk_max_chars,
            overlap_chars=configured.chunk_overlap_chars,
        )
        assert replay.action == "unchanged"
        assert (await client.count(collection, exact=True)).count == first.chunks

        old_records, _ = await client.scroll(collection, limit=100, with_payload=True)
        old_ids = {str(record.id) for record in old_records}
        replaced = await replace_runbook(
            client,
            collection,
            runbook(
                version=2,
                content=runbook(version=2).content + "\n\n## Escalation\nPage payments on-call.",
            ),
            embedding,
            max_chars=configured.chunk_max_chars,
            overlap_chars=configured.chunk_overlap_chars,
        )
        assert replaced.action == "replaced"
        assert replaced.version == 2
        new_records, _ = await client.scroll(collection, limit=100, with_payload=True)
        new_ids = {str(record.id) for record in new_records}
        assert new_ids.isdisjoint(old_ids)
        assert {record.payload["version"] for record in new_records} == {2}
        assert all(record.payload["is_current"] is True for record in new_records)
        assert (await client.count(collection, exact=True)).count == replaced.chunks

        with pytest.raises(RunbookVersionConflict):
            await replace_runbook(
                client,
                collection,
                runbook(version=2, content=runbook(version=2).content + "changed"),
                embedding,
                max_chars=configured.chunk_max_chars,
                overlap_chars=configured.chunk_overlap_chars,
            )
    finally:
        await embedding.aclose()
        try:
            await client.delete_collection(collection)
        finally:
            await client.close()


@pytest.mark.asyncio
async def test_hybrid_retrieval_is_tenant_scoped_and_returns_distinct_runbooks(
    settings: Settings,
) -> None:
    client = await _client_or_skip()
    collection = f"test_ai_{uuid.uuid4().hex}"
    configured = settings.model_copy(update={"qdrant_collection": collection})
    embedding = HashEmbeddingProvider(dimension=configured.embedding_dimension)
    try:
        await ensure_collection(client, configured, embedding)
        alpha = runbook(tenant="tenant-alpha", runbook_id="rb-alpha-payment", version=1)
        beta = runbook(tenant="tenant-beta", runbook_id="rb-beta-payment", version=1)
        for item in (alpha, beta):
            await replace_runbook(
                client,
                collection,
                item,
                embedding,
                max_chars=configured.chunk_max_chars,
                overlap_chars=configured.chunk_overlap_chars,
            )

        retriever = RunbookRetriever(client, embedding, configured)
        result = await retriever.retrieve(
            "tenant-alpha",
            "customers cannot complete checkout because card charges are rejected",
        )
        assert result.mode == "hybrid"
        assert result.sources
        assert {source.runbook_id for source in result.sources} == {"rb-alpha-payment"}
        assert len({source.runbook_id for source in result.sources}) == len(result.sources)
        assert all(source.version == 1 for source in result.sources)

        beta_result = await retriever.retrieve("tenant-beta", "payment authorization failure")
        assert beta_result.sources
        assert {source.runbook_id for source in beta_result.sources} == {"rb-beta-payment"}
    finally:
        await embedding.aclose()
        try:
            await client.delete_collection(collection)
        finally:
            await client.close()


@pytest.mark.asyncio
async def test_collection_dimension_mismatch_is_rejected(settings: Settings) -> None:
    client = await _client_or_skip()
    collection = f"test_ai_{uuid.uuid4().hex}"
    configured = settings.model_copy(update={"qdrant_collection": collection})
    small = HashEmbeddingProvider(dimension=32)
    large = HashEmbeddingProvider(dimension=64)
    try:
        await ensure_collection(client, configured, small)
        with pytest.raises(EmbeddingSchemaMismatch):
            await ensure_collection(client, configured, large)
    finally:
        await small.aclose()
        await large.aclose()
        try:
            await client.delete_collection(collection)
        finally:
            await client.close()
