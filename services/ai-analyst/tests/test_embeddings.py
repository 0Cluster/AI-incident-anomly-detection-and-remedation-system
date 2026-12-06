import json

import httpx
import pytest
from pydantic import SecretStr

from ai_analyst.embeddings import (
    HashEmbeddingProvider,
    OpenAICompatibleEmbeddingProvider,
)
from ai_analyst.errors import EmbeddingError, EmbeddingSchemaMismatch


@pytest.mark.asyncio
async def test_hash_embedding_is_deterministic_and_normalized() -> None:
    provider = HashEmbeddingProvider(dimension=32)
    first = await provider.embed_query("Payment Authorization failure")
    second = await provider.embed_query("payment authorization failure")
    document = (await provider.embed_documents(["payment authorization failure"]))[0]
    assert first == second == document
    assert len(first) == 32
    assert abs(sum(value * value for value in first) - 1.0) < 1e-9
    assert provider.model_id == "local-hash-v1"


@pytest.mark.asyncio
async def test_hash_embedding_rejects_empty_text() -> None:
    provider = HashEmbeddingProvider(dimension=32)
    with pytest.raises(EmbeddingError, match="empty"):
        await provider.embed_query("   ")


@pytest.mark.asyncio
async def test_openai_embedding_adapter_uses_configured_model_and_dimension() -> None:
    requests: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer test-key"
        body = json.loads(request.content)
        requests.append(body)
        inputs = body["input"]
        data = [
            {"index": index, "embedding": [float(index + 1), 0.0, 0.0, 1.0]}
            for index in range(len(inputs))
        ]
        return httpx.Response(200, json={"data": data})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embedding.example/v1",
        api_key=SecretStr("test-key"),
        model_id="test-embedding",
        dimension=4,
        batch_size=2,
        client=client,
    )
    vectors = await provider.embed_documents(["one", "two", "three"])
    assert len(vectors) == 3
    assert all(len(vector) == 4 for vector in vectors)
    assert [request["model"] for request in requests] == ["test-embedding", "test-embedding"]
    await client.aclose()


@pytest.mark.asyncio
async def test_openai_embedding_adapter_rejects_dimension_mismatch() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0, 0.0]}]})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embedding.example/v1",
        api_key=SecretStr("test-key"),
        model_id="test-embedding",
        dimension=4,
        client=client,
    )
    with pytest.raises(EmbeddingSchemaMismatch):
        await provider.embed_query("one")
    await client.aclose()


@pytest.mark.asyncio
async def test_openai_embedding_retries_transient_errors_with_backoff() -> None:
    calls: list[int] = []
    delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) < 3:
            return httpx.Response(429 if len(calls) == 1 else 503)
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0, 0.0]}]})

    async def sleep(delay: float) -> None:
        delays.append(delay)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embedding.example/v1",
        api_key=SecretStr("test-key"),
        model_id="test-embedding",
        dimension=2,
        max_retries=2,
        retry_base_seconds=0.1,
        client=client,
        sleep=sleep,
    )
    assert await provider.embed_query("one") == [1.0, 0.0]
    assert len(calls) == 3
    assert delays == [pytest.approx(0.1), pytest.approx(0.2)]
    await client.aclose()


@pytest.mark.asyncio
async def test_openai_embedding_gives_up_after_bounded_retries() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    async def sleep(_delay: float) -> None:
        return None

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embedding.example/v1",
        api_key=SecretStr("test-key"),
        model_id="test-embedding",
        dimension=2,
        max_retries=1,
        client=client,
        sleep=sleep,
    )
    with pytest.raises(EmbeddingError, match="503"):
        await provider.embed_query("one")
    await client.aclose()


@pytest.mark.asyncio
async def test_openai_embedding_does_not_retry_a_client_error() -> None:
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(401)

    async def sleep(_delay: float) -> None:
        return None

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://embedding.example/v1",
        api_key=SecretStr("test-key"),
        model_id="test-embedding",
        dimension=2,
        max_retries=3,
        client=client,
        sleep=sleep,
    )
    with pytest.raises(EmbeddingError, match="401"):
        await provider.embed_query("one")
    assert len(calls) == 1
    await client.aclose()


def test_embedding_identity_distinguishes_hash_from_semantic() -> None:
    hash_identity = HashEmbeddingProvider(dimension=8, model_id="local-hash-v1").identity()
    assert hash_identity["embedding_semantic"] is False
    assert hash_identity["embedding_dimension"] == 8
    assert HashEmbeddingProvider(dimension=8).semantic is False
