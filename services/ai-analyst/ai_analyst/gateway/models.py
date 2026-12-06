"""Provider-independent LLM gateway contracts.

Nothing here holds a credential: a provider configuration names the environment
variable that holds its key. Messages, tool schemas, and response formats are
plain JSON-compatible values so the gateway stays independent of any SDK.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal
from urllib.parse import urlsplit

from ai_analyst.models import ProviderUsage

Capability = Literal[
    "chat", "streaming", "tools", "json_mode", "json_schema", "embeddings", "usage"
]
ALL_CAPABILITIES: frozenset[str] = frozenset(
    {"chat", "streaming", "tools", "json_mode", "json_schema", "embeddings", "usage"}
)

MAX_NAME_CHARS = 64
MAX_MODEL_CHARS = 128
MAX_URL_CHARS = 512
MAX_MESSAGES = 256
MAX_MESSAGE_CHARS = 256 * 1024
MAX_TOOLS = 64
MAX_OUTPUT_TOKENS = 32_768
MAX_TIMEOUT_SECONDS = 300.0
MAX_PRICE_PER_MILLION = 10_000.0


def _validate_name(value: str, field_name: str) -> str:
    if (
        not value
        or len(value) > MAX_NAME_CHARS
        or not all(character.isalnum() or character in "._:-" for character in value)
    ):
        raise ValueError(f"{field_name} must be a bounded identifier")
    return value


def _validate_url(value: str) -> str:
    parsed = urlsplit(value)
    if (
        not value
        or len(value) > MAX_URL_CHARS
        or parsed.scheme not in {"http", "https"}
        or not parsed.hostname
    ):
        raise ValueError("base_url must be an http(s) URL with a host")
    return value


@dataclass(frozen=True, slots=True)
class ProviderCapabilities:
    streaming: bool = True
    tools: bool = False
    json_mode: bool = False
    json_schema: bool = False
    embeddings: bool = False
    usage: bool = True

    def supports(self, capability: str) -> bool:
        return {
            "chat": True,
            "streaming": self.streaming,
            "tools": self.tools,
            "json_mode": self.json_mode,
            "json_schema": self.json_schema,
            "embeddings": self.embeddings,
            "usage": self.usage,
        }.get(capability, False)

    def names(self) -> tuple[str, ...]:
        result = ["chat"]
        for name in sorted(ALL_CAPABILITIES - {"chat"}):
            if self.supports(name):
                result.append(name)
        return tuple(result)

    @classmethod
    def from_mapping(cls, value: Mapping[str, object] | None) -> ProviderCapabilities:
        value = value or {}
        unknown = set(value) - ALL_CAPABILITIES
        if unknown:
            raise ValueError(f"unknown capabilities: {sorted(unknown)}")
        defaults = cls()
        return cls(
            streaming=bool(value.get("streaming", defaults.streaming)),
            tools=bool(value.get("tools", defaults.tools)),
            json_mode=bool(value.get("json_mode", defaults.json_mode)),
            json_schema=bool(value.get("json_schema", defaults.json_schema)),
            embeddings=bool(value.get("embeddings", defaults.embeddings)),
            usage=bool(value.get("usage", defaults.usage)),
        )


@dataclass(frozen=True, slots=True)
class ProviderConfig:
    """One provider endpoint. The API key lives in ``api_key_env``'s value."""

    name: str
    base_url: str
    model: str
    api_key_env: str
    capabilities: ProviderCapabilities = field(default_factory=ProviderCapabilities)
    max_tokens_field: str = "max_tokens"
    include_stream_usage: bool = True
    timeout_seconds: float = 60.0
    max_retries: int = 2
    input_price_per_million: float | None = None
    output_price_per_million: float | None = None
    extra_headers: tuple[tuple[str, str], ...] = ()
    preset: str | None = None

    def __post_init__(self) -> None:
        _validate_name(self.name, "provider name")
        _validate_url(self.base_url)
        if not self.model or len(self.model) > MAX_MODEL_CHARS:
            raise ValueError("model must be 1-128 characters")
        _validate_name(self.api_key_env, "api_key_env")
        if self.max_tokens_field not in {"max_tokens", "max_completion_tokens"}:
            raise ValueError("unsupported max_tokens_field")
        if not 0.1 <= self.timeout_seconds <= MAX_TIMEOUT_SECONDS:
            raise ValueError("timeout_seconds out of bounds")
        if not 0 <= self.max_retries <= 5:
            raise ValueError("max_retries out of bounds")
        for price in (self.input_price_per_million, self.output_price_per_million):
            if price is not None and not 0 <= price <= MAX_PRICE_PER_MILLION:
                raise ValueError("price out of bounds")
        if len(self.extra_headers) > 16:
            raise ValueError("too many extra headers")
        for header, value in self.extra_headers:
            if (
                not header
                or len(header) > 128
                or len(value) > 512
                or any(character in "\r\n" for character in header + value)
            ):
                raise ValueError("invalid extra header")

    def has_pricing(self) -> bool:
        return self.input_price_per_million is not None and (
            self.output_price_per_million is not None
        )

    def estimate_cost(self, usage: ProviderUsage) -> float | None:
        if not self.has_pricing():
            return None
        input_price = self.input_price_per_million or 0.0
        output_price = self.output_price_per_million or 0.0
        input_tokens = usage.input_tokens or 0
        output_tokens = usage.output_tokens or 0
        return (input_tokens / 1_000_000.0) * input_price + (
            output_tokens / 1_000_000.0
        ) * output_price

    def redacted(self) -> dict[str, object]:
        return {
            "name": self.name,
            "base_url": self.base_url,
            "model": self.model,
            "api_key_env": self.api_key_env,
            "capabilities": list(self.capabilities.names()),
            "pricing_configured": self.has_pricing(),
        }


@dataclass(frozen=True, slots=True)
class ModelRoute:
    """Ordered provider fallback chain for one logical model name."""

    name: str
    providers: tuple[str, ...]
    model: str | None = None
    required: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        _validate_name(self.name, "route name")
        if not self.providers or len(self.providers) > 8:
            raise ValueError("a route needs 1-8 providers")
        if len(set(self.providers)) != len(self.providers):
            raise ValueError("duplicate provider in route")
        if self.model is not None and (not self.model or len(self.model) > MAX_MODEL_CHARS):
            raise ValueError("invalid route model")
        unknown = set(self.required) - ALL_CAPABILITIES
        if unknown:
            raise ValueError(f"unknown required capabilities: {sorted(unknown)}")


@dataclass(frozen=True, slots=True)
class GatewayRequest:
    messages: tuple[dict[str, object], ...]
    max_output_tokens: int = 512
    temperature: float = 0.1
    tools: tuple[dict[str, object], ...] = ()
    tool_choice: str | None = None
    response_format: dict[str, object] | None = None
    stop: tuple[str, ...] = ()
    timeout_seconds: float | None = None
    estimated_input_tokens: int = 0

    def __post_init__(self) -> None:
        if not self.messages or len(self.messages) > MAX_MESSAGES:
            raise ValueError("messages must be 1-256 entries")
        total = 0
        for message in self.messages:
            if not isinstance(message, dict) or "role" not in message:
                raise ValueError("each message needs a role")
            total += len(str(message.get("content") or ""))
        if total > MAX_MESSAGE_CHARS:
            raise ValueError("messages exceed the size bound")
        if not 1 <= self.max_output_tokens <= MAX_OUTPUT_TOKENS:
            raise ValueError("max_output_tokens out of bounds")
        if not 0.0 <= self.temperature <= 2.0:
            raise ValueError("temperature out of bounds")
        if len(self.tools) > MAX_TOOLS:
            raise ValueError("too many tools")
        if self.timeout_seconds is not None and not (
            0.1 <= self.timeout_seconds <= MAX_TIMEOUT_SECONDS
        ):
            raise ValueError("timeout_seconds out of bounds")
        if self.estimated_input_tokens < 0:
            raise ValueError("estimated_input_tokens must be non-negative")


@dataclass(frozen=True, slots=True)
class GatewayContext:
    tenant_id: str
    request_id: str
    token_budget: int | None = None
    deadline_seconds: float | None = None
    route: str = "default"


@dataclass(frozen=True, slots=True)
class FallbackRecord:
    from_provider: str | None
    to_provider: str | None
    reason: str
    attempts: int


@dataclass(frozen=True, slots=True)
class GatewayResult:
    text: str
    tool_calls: tuple[dict[str, object], ...]
    finish_reason: str
    provider: str
    model: str
    usage: ProviderUsage
    cost_usd: float | None
    fallbacks: tuple[FallbackRecord, ...]
    latency_ms: int

    def identity(self) -> dict[str, object]:
        return {
            "provider": self.provider,
            "model": self.model,
            "fallbacks": [
                {
                    "from": fallback.from_provider,
                    "to": fallback.to_provider,
                    "reason": fallback.reason,
                    "attempts": fallback.attempts,
                }
                for fallback in self.fallbacks
            ],
            "cost_usd": self.cost_usd,
        }


@dataclass(frozen=True, slots=True)
class ChatRequest:
    """Adapter-level request, already resolved for one provider."""

    model: str
    messages: tuple[dict[str, object], ...]
    max_output_tokens: int
    temperature: float
    tools: tuple[dict[str, object], ...] = ()
    tool_choice: str | None = None
    response_format: dict[str, object] | None = None
    stop: tuple[str, ...] = ()
    stream: bool = False
    timeout_seconds: float = 60.0
    max_tokens_field: str = "max_tokens"
    include_stream_usage: bool = True


@dataclass(frozen=True, slots=True)
class ChatResponse:
    text: str
    tool_calls: tuple[dict[str, object], ...]
    finish_reason: str
    usage: ProviderUsage


@dataclass(frozen=True, slots=True)
class TextChunk:
    text: str


@dataclass(frozen=True, slots=True)
class ToolCallChunk:
    tool_calls: tuple[dict[str, object], ...]


@dataclass(frozen=True, slots=True)
class UsageChunk:
    usage: ProviderUsage


@dataclass(frozen=True, slots=True)
class FinishChunk:
    finish_reason: str


StreamChunk = TextChunk | ToolCallChunk | UsageChunk | FinishChunk


def estimate_tokens(text: str) -> int:
    """Conservative, provider-independent token estimate (4 chars per token)."""
    return max(1, math.ceil(len(text) / 4))
