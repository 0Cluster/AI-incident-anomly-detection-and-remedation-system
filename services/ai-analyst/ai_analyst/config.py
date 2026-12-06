"""Environment-backed configuration for the AI analyst slice.

All credentials are read from the environment (or an explicitly exported
``.env`` file). Nothing in this module logs a secret. The service deliberately
requires a server-side bearer token mapping instead of accepting a tenant ID
from the request body.
"""

from __future__ import annotations

import json
from datetime import date
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

ProviderName = Literal["mock", "openai_compatible"]
EmbeddingName = Literal["hash", "openai_compatible"]
QuotaBackendName = Literal["memory", "redis"]


def _safe_url(value: str | None) -> str | None:
    """Return a URL with userinfo and path removed for redacted diagnostics."""

    if not value:
        return None
    parsed = urlsplit(value)
    if parsed.scheme and parsed.hostname:
        port = f":{parsed.port}" if parsed.port else ""
        return f"{parsed.scheme}://{parsed.hostname}{port}"
    return "<configured>"


class Settings(BaseSettings):
    """Runtime settings.

    Environment names are prefixed with ``AI_ANALYST_``. For example,
    ``AI_ANALYST_LLM_PROVIDER=mock`` maps to ``llm_provider``.
    """

    model_config = SettingsConfigDict(
        env_prefix="AI_ANALYST_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
    )

    app_env: str = Field(default="local", min_length=1, max_length=32)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # Trusted local authentication. The token maps to one tenant. This is a
    # local slice, not a production identity provider. The API factory rejects
    # a missing token; the ingestion CLI does not need authentication.
    auth_token: SecretStr | None = Field(
        default=None, description="Bearer token accepted by this service"
    )
    auth_tenant: str = Field(
        default="local-tenant", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$"
    )

    # Qdrant
    qdrant_url: str = "http://127.0.0.1:6333"
    qdrant_api_key: SecretStr | None = None
    qdrant_collection: str = Field(default="runbook_chunks_v1", min_length=1, max_length=128)
    qdrant_timeout_seconds: float = Field(default=10.0, gt=0, le=60)

    # Embeddings. The hash adapter is deterministic and offline. The
    # OpenAI-compatible adapter is for a real configured embedding service.
    embedding_provider: EmbeddingName = "hash"
    embedding_model: str = Field(default="local-hash-v1", min_length=1, max_length=128)
    embedding_dimension: int = Field(default=256, ge=8, le=4096)
    embedding_base_url: str | None = None
    embedding_api_key: SecretStr | None = None
    embedding_batch_size: int = Field(default=32, ge=1, le=128)
    embedding_timeout_seconds: float = Field(default=15.0, gt=0, le=120)

    # Hosted LLM adapter. The mock provider is always available offline.
    llm_provider: ProviderName = "mock"
    llm_model: str = Field(default="mock-grounded-v1", min_length=1, max_length=128)
    llm_base_url: str | None = None
    llm_api_key: SecretStr | None = None
    llm_max_tokens_field: Literal["max_tokens", "max_completion_tokens"] = "max_tokens"
    llm_include_usage: bool = True
    llm_temperature: float = Field(default=0.1, ge=0.0, le=2.0)
    llm_connect_timeout_seconds: float = Field(default=5.0, gt=0, le=30)
    llm_read_timeout_seconds: float = Field(default=60.0, gt=0, le=180)
    llm_write_timeout_seconds: float = Field(default=10.0, gt=0, le=60)
    llm_pool_timeout_seconds: float = Field(default=5.0, gt=0, le=60)
    # Gateway configuration. Provider entries name the environment variable
    # that holds their key; no key is ever stored in these JSON documents.
    llm_providers_json: str | None = None
    llm_routes_json: str | None = None
    llm_max_attempts: int = Field(default=2, ge=1, le=5)
    llm_backoff_base_seconds: float = Field(default=0.2, gt=0, le=10)
    llm_backoff_max_seconds: float = Field(default=2.0, gt=0, le=60)
    llm_circuit_failures: int = Field(default=5, ge=1, le=100)
    llm_circuit_cooldown_seconds: float = Field(default=30.0, ge=1, le=3600)
    llm_tenant_token_budget: int | None = Field(default=None, ge=1)
    # Optional stdio MCP server providing live service evidence, as JSON:
    # {"command": "...", "args": [...], "env": {...}, "cwd": "..."}.
    service_mcp_json: str | None = None
    service_mcp_timeout_seconds: float = Field(default=5.0, gt=0, le=60)
    # Local file for durable investigation state. Requests never supply a path.
    investigation_store_path: str | None = None
    investigation_max_records: int = Field(default=1_000, ge=1, le=100_000)
    provider_max_concurrency: int = Field(default=4, ge=1, le=32)
    provider_queue_wait_seconds: float = Field(default=2.0, gt=0, le=30)
    provider_max_retries: int = Field(default=0, ge=0, le=0)

    # Request/stream budgets
    request_timeout_seconds: float = Field(default=90.0, gt=0, le=300)
    max_request_bytes: int = Field(default=64 * 1024, ge=1024, le=1024 * 1024)
    max_total_tokens: int = Field(default=4096, ge=512, le=32768)
    max_context_tokens: int = Field(default=2400, ge=256, le=16384)
    max_output_tokens: int = Field(default=512, ge=1, le=2048)
    prompt_overhead_tokens: int = Field(default=300, ge=0, le=2048)

    # Retrieval
    retrieval_candidate_limit: int = Field(default=30, ge=6, le=200)
    retrieval_top_k: int = Field(default=3, ge=1, le=3)
    retrieval_rrf_k: int = Field(default=60, ge=1, le=1000)
    retrieval_degraded_mode: Literal["single_branch", "fail"] = "single_branch"
    chunk_max_chars: int = Field(default=900, ge=200, le=4000)
    chunk_overlap_chars: int = Field(default=120, ge=0, le=1000)

    # Optional quota. The memory backend is intentionally not a multi-worker
    # guarantee; the Redis backend is the distributed adapter.
    quota_enabled: bool = False
    quota_backend: QuotaBackendName = "memory"
    quota_redis_url: str = "redis://127.0.0.1:6379/0"
    quota_initial_balance: int = Field(default=100_000, ge=0)
    quota_reservation_ttl_seconds: int = Field(default=300, ge=60, le=3600)

    # Prices are configuration, never invented defaults. Cost is an estimate
    # unless a billing system reconciles it later.
    price_input_per_million_tokens: float | None = Field(default=None, ge=0)
    price_output_per_million_tokens: float | None = Field(default=None, ge=0)
    price_version: str | None = Field(default=None, max_length=64)
    price_effective_date: date | None = None

    # Telemetry export. Off by default: the local exporter keeps redacted spans
    # in memory. Both network exporters are opt-in and failure-isolated.
    otlp_endpoint: str | None = None
    otlp_headers: SecretStr | None = None
    otlp_service_name: str = Field(default="ai-analyst", min_length=1, max_length=128)
    telemetry_timeout_seconds: float = Field(default=2.0, gt=0, le=30)
    telemetry_max_retries: int = Field(default=2, ge=0, le=5)
    telemetry_max_batch: int = Field(default=256, ge=1, le=1024)
    langfuse_enabled: bool = False
    langfuse_host: str | None = None
    langfuse_public_key: SecretStr | None = None
    langfuse_secret_key: SecretStr | None = None

    @field_validator("auth_token")
    @classmethod
    def _token_is_not_trivial(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and len(value.get_secret_value()) < 16:
            raise ValueError("AI_ANALYST_AUTH_TOKEN must be at least 16 characters")
        return value

    @field_validator("qdrant_url", "embedding_base_url", "llm_base_url", "otlp_endpoint",
                     "langfuse_host")
    @classmethod
    def _validate_url(cls, value: str | None) -> str | None:
        if value is None:
            return None
        parsed = urlsplit(value)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("must be an http(s) URL with a host")
        return value

    @model_validator(mode="after")
    def _validate_combinations(self) -> Settings:
        if self.llm_backoff_base_seconds > self.llm_backoff_max_seconds:
            raise ValueError("llm backoff base must not exceed the maximum")

        if self.llm_provider == "openai_compatible" and not self.llm_providers_json:
            if not self.llm_base_url or not self.llm_api_key or not self.llm_model:
                raise ValueError(
                    "openai_compatible LLM requires AI_ANALYST_LLM_BASE_URL, "
                    "AI_ANALYST_LLM_API_KEY, and AI_ANALYST_LLM_MODEL"
                )
            if self.llm_model == "mock-grounded-v1":
                raise ValueError("configure a real AI_ANALYST_LLM_MODEL for the hosted provider")

        if self.embedding_provider == "openai_compatible":
            if (
                not self.embedding_base_url
                or not self.embedding_api_key
                or not self.embedding_model
            ):
                raise ValueError(
                    "openai_compatible embeddings require AI_ANALYST_EMBEDDING_BASE_URL, "
                    "AI_ANALYST_EMBEDDING_API_KEY, and AI_ANALYST_EMBEDDING_MODEL"
                )
            if self.embedding_model == "local-hash-v1":
                raise ValueError("configure a real embedding model for the hosted adapter")

        if self.max_context_tokens + self.max_output_tokens > self.max_total_tokens:
            raise ValueError(
                "AI_ANALYST_MAX_CONTEXT_TOKENS + AI_ANALYST_MAX_OUTPUT_TOKENS must not "
                "exceed AI_ANALYST_MAX_TOTAL_TOKENS"
            )

        if self.prompt_overhead_tokens >= self.max_context_tokens:
            raise ValueError("prompt overhead must be smaller than the context budget")

        if self.retrieval_top_k > self.retrieval_candidate_limit:
            raise ValueError("retrieval_top_k must not exceed retrieval_candidate_limit")

        if self.chunk_overlap_chars >= self.chunk_max_chars:
            raise ValueError("chunk_overlap_chars must be smaller than chunk_max_chars")

        has_input_price = self.price_input_per_million_tokens is not None
        has_output_price = self.price_output_per_million_tokens is not None
        if has_input_price != has_output_price:
            raise ValueError("both input and output prices must be configured together")
        if has_input_price:
            if not self.price_version or not self.price_effective_date:
                raise ValueError(
                    "configured prices require AI_ANALYST_PRICE_VERSION and "
                    "AI_ANALYST_PRICE_EFFECTIVE_DATE"
                )
        elif self.price_version or self.price_effective_date:
            raise ValueError("price version/date require both token prices")

        if self.provider_max_retries != 0:
            raise ValueError("provider retries are not implemented; keep the value at 0")

        if self.langfuse_enabled and not (
            self.langfuse_host
            and self.langfuse_public_key
            and self.langfuse_secret_key
        ):
            raise ValueError(
                "AI_ANALYST_LANGFUSE_ENABLED requires AI_ANALYST_LANGFUSE_HOST, "
                "AI_ANALYST_LANGFUSE_PUBLIC_KEY, and AI_ANALYST_LANGFUSE_SECRET_KEY"
            )

        if self.otlp_headers is not None:
            try:
                parsed = json.loads(self.otlp_headers.get_secret_value())
            except (json.JSONDecodeError, TypeError) as exc:
                raise ValueError("AI_ANALYST_OTLP_HEADERS must be a JSON object") from exc
            if not isinstance(parsed, dict):
                raise ValueError("AI_ANALYST_OTLP_HEADERS must be a JSON object")

        return self

    def redacted_summary(self) -> dict[str, object]:
        """Return diagnostics that are safe to log."""

        return {
            "app_env": self.app_env,
            "llm_provider": self.llm_provider,
            "llm_model": self.llm_model,
            "llm_base_url": _safe_url(self.llm_base_url),
            "embedding_provider": self.embedding_provider,
            "embedding_model": self.embedding_model,
            "embedding_dimension": self.embedding_dimension,
            "embedding_base_url": _safe_url(self.embedding_base_url),
            "qdrant_url": _safe_url(self.qdrant_url),
            "qdrant_collection": self.qdrant_collection,
            "retrieval_candidate_limit": self.retrieval_candidate_limit,
            "retrieval_top_k": self.retrieval_top_k,
            "max_context_tokens": self.max_context_tokens,
            "max_output_tokens": self.max_output_tokens,
            "quota_enabled": self.quota_enabled,
            "quota_backend": self.quota_backend,
            "price_version": self.price_version,
            "price_effective_date": (
                self.price_effective_date.isoformat() if self.price_effective_date else None
            ),
            "otlp_endpoint": _safe_url(self.otlp_endpoint),
            "otlp_service_name": self.otlp_service_name,
            "langfuse_enabled": self.langfuse_enabled,
            "langfuse_host": _safe_url(self.langfuse_host),
            "auth_configured": self.auth_token is not None,
            "llm_key_configured": self.llm_api_key is not None,
            "llm_gateway_configured": bool(self.llm_providers_json),
            "llm_routes_configured": bool(self.llm_routes_json),
            "service_mcp_configured": bool(self.service_mcp_json),
            "investigation_store_configured": bool(self.investigation_store_path),
            "embedding_key_configured": self.embedding_api_key is not None,
            "qdrant_key_configured": self.qdrant_api_key is not None,
            "otlp_headers_configured": self.otlp_headers is not None,
            "langfuse_keys_configured": (
                self.langfuse_public_key is not None and self.langfuse_secret_key is not None
            ),
        }
