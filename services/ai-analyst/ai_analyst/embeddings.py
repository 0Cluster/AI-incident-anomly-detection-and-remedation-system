"""Configurable embedding adapters.

The default hash adapter is deliberately simple, deterministic, offline and
lexical. It exists so the retrieval/ingestion plumbing can be tested without a
billable embedding request. It is not a learned semantic embedding model.
The OpenAI-compatible adapter is used when a real embedding service is
configured, and it must use the same model/dimension for ingestion and queries.
"""

from __future__ import annotations

import hashlib
import math
import re
import unicodedata
from collections.abc import Sequence
from typing import Protocol

import httpx
from pydantic import SecretStr

from ai_analyst.config import Settings
from ai_analyst.errors import EmbeddingError, EmbeddingSchemaMismatch

_TOKEN_RE = re.compile(r"[a-z0-9_]+")
_MAX_EMBEDDING_INPUT_CHARS = 20_000


class EmbeddingProvider(Protocol):
    model_id: str
    dimension: int

    async def embed_documents(self, texts: Sequence[str]) -> list[list[float]]: ...

    async def embed_query(self, text: str) -> list[float]: ...

    async def aclose(self) -> None: ...


def normalize_text(text: str) -> str:
    return unicodedata.normalize("NFKC", text).strip().lower()


def _validate_vector(vector: Sequence[float], dimension: int) -> list[float]:
    if len(vector) != dimension:
        raise EmbeddingSchemaMismatch(
            f"embedding dimension {len(vector)} does not match configured dimension {dimension}"
        )
    result = [float(value) for value in vector]
    if not all(math.isfinite(value) for value in result):
        raise EmbeddingSchemaMismatch("embedding contains a non-finite value")
    if not any(value != 0.0 for value in result):
        raise EmbeddingSchemaMismatch("embedding is an all-zero vector")
    return result


class HashEmbeddingProvider:
    """Deterministic lexical hashing embedding for offline tests and demos."""

    def __init__(self, dimension: int = 256, model_id: str = "local-hash-v1") -> None:
        if dimension < 8:
            raise ValueError("embedding dimension must be at least 8")
        self.dimension = dimension
        self.model_id = model_id

    def _embed_one(self, text: str) -> list[float]:
        normalized = normalize_text(text)
        if not normalized:
            raise EmbeddingError("cannot embed empty text")
        if len(normalized) > _MAX_EMBEDDING_INPUT_CHARS:
            normalized = normalized[:_MAX_EMBEDDING_INPUT_CHARS]
        tokens = _TOKEN_RE.findall(normalized)
        if not tokens:
            raise EmbeddingError("text contains no embeddable tokens")
        features: list[tuple[str, float]] = [(token, 1.0) for token in tokens]
        features.extend(
            (f"{left}_{right}", 0.5) for left, right in zip(tokens, tokens[1:], strict=False)
        )
        vector = [0.0] * self.dimension
        for feature, weight in features:
            digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
            index = int.from_bytes(digest[:4], "big") % self.dimension
            sign = 1.0 if digest[4] & 1 else -1.0
            vector[index] += sign * weight
        norm = math.sqrt(sum(value * value for value in vector))
        if norm == 0.0:
            raise EmbeddingError("text produced a zero-length embedding")
        return [value / norm for value in vector]

    async def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        return [_validate_vector(self._embed_one(text), self.dimension) for text in texts]

    async def embed_query(self, text: str) -> list[float]:
        return _validate_vector(self._embed_one(text), self.dimension)

    async def aclose(self) -> None:
        return None


class OpenAICompatibleEmbeddingProvider:
    """Embeddings via an OpenAI-compatible ``/embeddings`` endpoint."""

    def __init__(
        self,
        *,
        base_url: str,
        api_key: SecretStr,
        model_id: str,
        dimension: int,
        batch_size: int = 32,
        timeout_seconds: float = 15.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if dimension <= 0:
            raise ValueError("embedding dimension must be positive")
        self.model_id = model_id
        self.dimension = dimension
        self._batch_size = batch_size
        self._endpoint = base_url.rstrip("/") + "/embeddings"
        self._headers = {"Authorization": f"Bearer {api_key.get_secret_value()}"}
        self._owned_client = client is None
        self._client = client or httpx.AsyncClient(timeout=httpx.Timeout(timeout_seconds))

    async def _request_batch(self, batch: Sequence[str]) -> list[list[float]]:
        try:
            response = await self._client.post(
                self._endpoint,
                json={"model": self.model_id, "input": list(batch)},
                headers=self._headers,
            )
        except httpx.HTTPError as exc:
            raise EmbeddingError(f"embedding request failed: {type(exc).__name__}") from exc
        if response.status_code >= 400:
            raise EmbeddingError(f"embedding endpoint returned HTTP {response.status_code}")
        try:
            payload = response.json()
            data = payload["data"]
            ordered = sorted(data, key=lambda item: int(item.get("index", 0)))
            vectors = [item["embedding"] for item in ordered]
        except (KeyError, TypeError, ValueError) as exc:
            raise EmbeddingError("embedding endpoint returned an invalid response") from exc
        if len(vectors) != len(batch):
            raise EmbeddingError("embedding endpoint returned the wrong number of vectors")
        return [_validate_vector(vector, self.dimension) for vector in vectors]

    async def embed_documents(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        results: list[list[float]] = []
        for start in range(0, len(texts), self._batch_size):
            batch = texts[start : start + self._batch_size]
            results.extend(await self._request_batch(batch))
        return results

    async def embed_query(self, text: str) -> list[float]:
        vectors = await self._request_batch([text])
        return vectors[0]

    async def aclose(self) -> None:
        if self._owned_client:
            await self._client.aclose()


def build_embedding_provider(settings: Settings) -> EmbeddingProvider:
    if settings.embedding_provider == "hash":
        return HashEmbeddingProvider(
            dimension=settings.embedding_dimension,
            model_id=settings.embedding_model,
        )
    if settings.embedding_provider == "openai_compatible":
        if not settings.embedding_base_url or not settings.embedding_api_key:
            raise EmbeddingError("openai_compatible embedding settings are incomplete")
        return OpenAICompatibleEmbeddingProvider(
            base_url=settings.embedding_base_url,
            api_key=settings.embedding_api_key,
            model_id=settings.embedding_model,
            dimension=settings.embedding_dimension,
            batch_size=settings.embedding_batch_size,
            timeout_seconds=settings.embedding_timeout_seconds,
        )
    raise EmbeddingError(f"unsupported embedding provider: {settings.embedding_provider}")
