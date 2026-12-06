"""Provider-neutral streaming protocol and events."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Protocol

from ai_analyst.models import ProviderUsage


@dataclass(frozen=True, slots=True)
class LLMRequest:
    messages: tuple[dict[str, str], ...]
    max_output_tokens: int
    temperature: float
    request_id: str
    # Optional caller identity for per-tenant accounting in the gateway.
    tenant_id: str = ""


@dataclass(frozen=True, slots=True)
class TokenDelta:
    text: str


@dataclass(frozen=True, slots=True)
class UsageReported:
    usage: ProviderUsage


@dataclass(frozen=True, slots=True)
class StreamDone:
    finish_reason: str = "stop"


ProviderEvent = TokenDelta | UsageReported | StreamDone


class ProviderStream(Protocol):
    def events(self) -> AsyncIterator[ProviderEvent]: ...

    async def aclose(self) -> None: ...


class LLMProvider(Protocol):
    provider_name: str
    model_id: str

    async def start_stream(self, request: LLMRequest) -> ProviderStream: ...

    async def aclose(self) -> None: ...


def provider_error_category(status_code: int) -> str:
    if status_code in {401, 403}:
        return "provider_auth"
    if status_code == 429:
        return "provider_rate_limit"
    if 400 <= status_code < 500:
        return "provider_request"
    if 500 <= status_code < 600:
        return "provider_upstream"
    return "provider_http"
