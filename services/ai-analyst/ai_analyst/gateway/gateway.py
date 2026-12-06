"""Provider-independent LLM gateway: routing, resilience, budgets, accounting.

The gateway is the only path from the application to a model provider. It
resolves a logical route to an ordered provider list, applies capability
checks, circuit breakers, bounded retries with exponential backoff and jitter,
and falls back only when the failure is one a different provider may survive.

Every result names the provider and model actually used, and every fallback is
recorded with its reason. Models are never switched silently.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

import jsonschema

from ai_analyst.errors import ProviderError, QuotaExceeded
from ai_analyst.gateway.circuit import ProviderHealthRegistry
from ai_analyst.gateway.models import (
    ChatRequest,
    ChatResponse,
    FallbackRecord,
    FinishChunk,
    GatewayContext,
    GatewayRequest,
    GatewayResult,
    ModelRoute,
    ProviderCapabilities,
    ProviderConfig,
    StreamChunk,
    TextChunk,
    ToolCallChunk,
    UsageChunk,
    estimate_tokens,
)
from ai_analyst.gateway.registry import ProviderRegistry
from ai_analyst.gateway.usage import UsageLedger
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import (
    LLMRequest,
    ProviderEvent,
    ProviderStream,
    StreamDone,
    TokenDelta,
    UsageReported,
)

# A retry re-sends to the same provider. These categories can be transient.
RETRYABLE: frozenset[str] = frozenset(
    {"provider_rate_limit", "provider_upstream", "provider_timeout", "provider_network"}
)
# These may differ per provider, so moving to the next one is meaningful.
FALLBACK: frozenset[str] = RETRYABLE | frozenset(
    {"provider_auth", "provider_capability", "provider_protocol"}
)
# A malformed request will be malformed everywhere.
FATAL: frozenset[str] = frozenset({"provider_request", "provider_budget"})


class ChatAdapter(Protocol):
    provider_name: str
    model_id: str
    capabilities: ProviderCapabilities

    async def complete(self, request: ChatRequest) -> ChatResponse: ...

    def stream(self, request: ChatRequest) -> AsyncIterator[StreamChunk]: ...

    async def aclose(self) -> None: ...


@dataclass(frozen=True, slots=True)
class ProviderSelected:
    provider: str
    model: str


@dataclass(frozen=True, slots=True)
class GatewayDone:
    provider: str
    model: str
    finish_reason: str
    usage: ProviderUsage
    fallbacks: tuple[FallbackRecord, ...]


GatewayEvent = ProviderSelected | TextChunk | ToolCallChunk | UsageChunk | GatewayDone


class LlmGateway:
    def __init__(
        self,
        registry: ProviderRegistry,
        routes: Mapping[str, ModelRoute],
        adapters: Mapping[str, ChatAdapter],
        *,
        health: ProviderHealthRegistry | None = None,
        ledger: UsageLedger | None = None,
        max_attempts: int = 2,
        backoff_base_seconds: float = 0.2,
        backoff_max_seconds: float = 2.0,
        jitter: Callable[[], float] | None = None,
        sleep: Callable[[float], Any] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if not 1 <= max_attempts <= 5:
            raise ValueError("max_attempts out of bounds")
        if not 0.0 <= backoff_base_seconds <= 10.0 or not (
            backoff_base_seconds <= backoff_max_seconds <= 60.0
        ):
            raise ValueError("backoff bounds are invalid")
        missing = set(registry.names()) - set(adapters)
        if missing:
            raise ValueError(f"providers without an adapter: {sorted(missing)}")
        self.registry = registry
        self.routes = dict(routes)
        self.adapters = dict(adapters)
        self.health = health or ProviderHealthRegistry()
        self.ledger = ledger or UsageLedger()
        self.max_attempts = max_attempts
        self.backoff_base_seconds = backoff_base_seconds
        self.backoff_max_seconds = backoff_max_seconds
        self._jitter: Callable[[], float] = jitter or random.random
        self._sleep: Callable[[float], Any] = sleep or asyncio.sleep
        self._clock: Callable[[], float] = clock or time.monotonic

    def route(self, name: str) -> ModelRoute:
        try:
            return self.routes[name]
        except KeyError as error:
            raise ProviderError("provider_route") from error

    def _backoff(self, attempt: int) -> float:
        ceiling = min(
            self.backoff_max_seconds, self.backoff_base_seconds * (2 ** (attempt - 1))
        )
        # Full jitter: never longer than the bounded ceiling.
        delay: float = max(0.0, min(ceiling, ceiling * (0.5 + 0.5 * self._jitter())))
        return delay

    def _check_budget(self, request: GatewayRequest, context: GatewayContext) -> int:
        estimate = request.estimated_input_tokens + request.max_output_tokens
        if context.token_budget is not None and estimate > context.token_budget:
            raise ProviderError("provider_budget")
        remaining = self.ledger.remaining_tokens(context.tenant_id)
        if remaining is not None and estimate > remaining:
            raise QuotaExceeded("The tenant token budget is exhausted.")
        return estimate

    def _provider_for(self, name: str) -> tuple[ProviderConfig, ChatAdapter]:
        provider = self.registry.get(name)
        adapter = self.adapters[name]
        return provider, adapter

    def _capability_error(
        self,
        provider: ProviderConfig,
        adapter: ChatAdapter,
        route: ModelRoute,
        request: GatewayRequest,
        streaming: bool,
    ) -> str | None:
        capabilities = adapter.capabilities
        for required in route.required:
            if not capabilities.supports(required):
                return f"capability_missing:{required}"
        if streaming and not capabilities.streaming:
            return "capability_missing:streaming"
        if request.tools and not capabilities.tools:
            return "capability_missing:tools"
        if request.response_format:
            kind = str(request.response_format.get("type", ""))
            if kind == "json_schema" and not capabilities.json_schema:
                return "capability_missing:json_schema"
            if kind == "json_object" and not capabilities.json_mode:
                return "capability_missing:json_mode"
        return None

    def _chat_request(
        self,
        provider: ProviderConfig,
        route: ModelRoute,
        request: GatewayRequest,
        streaming: bool,
    ) -> ChatRequest:
        return ChatRequest(
            model=route.model or provider.model,
            messages=request.messages,
            max_output_tokens=request.max_output_tokens,
            temperature=request.temperature,
            tools=request.tools,
            tool_choice=request.tool_choice,
            response_format=request.response_format,
            stop=request.stop,
            stream=streaming,
            timeout_seconds=request.timeout_seconds or provider.timeout_seconds,
            max_tokens_field=provider.max_tokens_field,
            include_stream_usage=provider.include_stream_usage,
        )

    async def complete(
        self, request: GatewayRequest, context: GatewayContext
    ) -> GatewayResult:
        self._check_budget(request, context)
        route = self.route(context.route)
        fallbacks: list[FallbackRecord] = []
        last_error: ProviderError | None = None
        for index, name in enumerate(route.providers):
            provider, adapter = self._provider_for(name)
            next_name = route.providers[index + 1] if index + 1 < len(route.providers) else None
            capability = self._capability_error(provider, adapter, route, request, False)
            if capability is not None:
                fallbacks.append(FallbackRecord(name, next_name, capability, 0))
                continue
            breaker = self.health.breaker(name)
            if not breaker.allow(self._clock()):
                fallbacks.append(FallbackRecord(name, next_name, "circuit_open", 0))
                continue
            chat_request = self._chat_request(provider, route, request, False)
            attempts = 0
            for attempt in range(1, self.max_attempts + 1):
                attempts = attempt
                started = self._clock()
                try:
                    response = await adapter.complete(chat_request)
                    validate_structured_output(request, response.text)
                except ProviderError as error:
                    category = error.category
                    self.health.record_failure(
                        name, category, self._clock(), timeout=category == "provider_timeout"
                    )
                    last_error = error
                    if category in FATAL:
                        raise
                    if category in RETRYABLE and attempt < self.max_attempts:
                        await self._sleep(self._backoff(attempt))
                        continue
                    break
                latency_ms = int((self._clock() - started) * 1_000)
                self.health.record_success(name, self._clock())
                cost = provider.estimate_cost(response.usage)
                self.ledger.record(
                    context.tenant_id,
                    name,
                    chat_request.model,
                    response.usage,
                    cost,
                    fallback=bool(fallbacks),
                )
                return GatewayResult(
                    text=response.text,
                    tool_calls=response.tool_calls,
                    finish_reason=response.finish_reason,
                    provider=name,
                    model=chat_request.model,
                    usage=response.usage,
                    cost_usd=cost,
                    fallbacks=tuple(fallbacks),
                    latency_ms=latency_ms,
                )
            fallbacks.append(
                FallbackRecord(
                    name,
                    next_name,
                    last_error.category if last_error else "unknown",
                    attempts,
                )
            )
        if last_error is not None:
            raise last_error
        raise ProviderError("provider_unavailable")

    async def stream(
        self, request: GatewayRequest, context: GatewayContext
    ) -> AsyncIterator[GatewayEvent]:
        self._check_budget(request, context)
        route = self.route(context.route)
        fallbacks: list[FallbackRecord] = []
        last_error: ProviderError | None = None
        for index, name in enumerate(route.providers):
            provider, adapter = self._provider_for(name)
            next_name = route.providers[index + 1] if index + 1 < len(route.providers) else None
            capability = self._capability_error(provider, adapter, route, request, True)
            if capability is not None:
                fallbacks.append(FallbackRecord(name, next_name, capability, 0))
                continue
            breaker = self.health.breaker(name)
            if not breaker.allow(self._clock()):
                fallbacks.append(FallbackRecord(name, next_name, "circuit_open", 0))
                continue

            chat_request = self._chat_request(provider, route, request, True)
            iterator = adapter.stream(chat_request)
            emitted = False
            usage = ProviderUsage()
            finish_reason = "stop"
            try:
                first = await iterator.__anext__()
            except StopAsyncIteration:
                first = None
            except ProviderError as error:
                self.health.record_failure(
                    name,
                    error.category,
                    self._clock(),
                    timeout=error.category == "provider_timeout",
                )
                last_error = error
                await _close(iterator)
                fallbacks.append(FallbackRecord(name, next_name, error.category, 1))
                continue
            self.health.record_success(name, self._clock())
            yield ProviderSelected(provider=name, model=chat_request.model)
            pending: StreamChunk | None = first
            collected = ""
            while True:
                if pending is None:
                    try:
                        chunk = await iterator.__anext__()
                    except StopAsyncIteration:
                        break
                    except ProviderError as error:
                        # After the first token a fallback would duplicate
                        # output, so the error is surfaced instead.
                        await _close(iterator)
                        raise error from None
                else:
                    chunk = pending
                    pending = None
                if isinstance(chunk, TextChunk):
                    emitted = True
                    collected += chunk.text
                    yield chunk
                elif isinstance(chunk, ToolCallChunk):
                    emitted = True
                    yield chunk
                elif isinstance(chunk, UsageChunk):
                    usage = chunk.usage
                    yield chunk
                elif isinstance(chunk, FinishChunk):
                    finish_reason = chunk.finish_reason
            await _close(iterator)
            if request.response_format is not None and collected:
                validate_structured_output(request, collected)
            cost = provider.estimate_cost(usage)
            self.ledger.record(
                context.tenant_id,
                name,
                chat_request.model,
                usage,
                cost,
                fallback=bool(fallbacks),
            )
            if not emitted:
                finish_reason = finish_reason or "stop"
            yield GatewayDone(
                provider=name,
                model=chat_request.model,
                finish_reason=finish_reason,
                usage=usage,
                fallbacks=tuple(fallbacks),
            )
            return
        if last_error is not None:
            raise last_error
        raise ProviderError("provider_unavailable")

    async def aclose(self) -> None:
        for adapter in self.adapters.values():
            try:
                await adapter.aclose()
            except Exception:  # noqa: BLE001 - shutdown is best effort
                continue

    # ---- Existing LLMProvider protocol -----------------------------------

    def provider(self, route: str = "default") -> GatewayProvider:
        return GatewayProvider(self, route)


def validate_structured_output(request: GatewayRequest, text: str) -> None:
    """Validate a structured-output response before it is accepted.

    A provider that ignores ``response_format`` must not silently hand
    non-conforming text to the caller.
    """
    if request.response_format is None:
        return
    kind = str(request.response_format.get("type", ""))
    if kind not in {"json_object", "json_schema"}:
        return
    try:
        parsed = json.loads(text) if text else None
    except json.JSONDecodeError as error:
        raise ProviderError("provider_protocol") from error
    if kind == "json_object" and not isinstance(parsed, dict):
        raise ProviderError("provider_protocol")
    if not isinstance(parsed, (dict, list)):
        raise ProviderError("provider_protocol")
    if kind == "json_schema":
        spec = request.response_format.get("json_schema")
        schema = spec.get("schema") if isinstance(spec, dict) else None
        if not isinstance(schema, dict):
            raise ProviderError("provider_protocol")
        try:
            jsonschema.validate(instance=parsed, schema=schema)
        except jsonschema.ValidationError as error:
            raise ProviderError("provider_protocol") from error


async def _close(iterator: object) -> None:
    close = getattr(iterator, "aclose", None)
    if close is not None:
        try:
            await close()
        except Exception:  # noqa: BLE001 - closing a failed stream
            return


class GatewayProviderStream:
    def __init__(self, gateway: LlmGateway, request: LLMRequest, route: str) -> None:
        self._gateway = gateway
        self._request = request
        self._route = route
        self._iterator: AsyncIterator[GatewayEvent] | None = None

    async def events(self) -> AsyncIterator[ProviderEvent]:
        request = GatewayRequest(
            messages=tuple(dict(message) for message in self._request.messages),
            max_output_tokens=self._request.max_output_tokens,
            temperature=self._request.temperature,
            estimated_input_tokens=sum(
                estimate_tokens(str(message.get("content") or ""))
                for message in self._request.messages
            ),
        )
        context = GatewayContext(
            tenant_id=getattr(self._request, "tenant_id", "") or "unknown",
            request_id=self._request.request_id,
            route=self._route,
        )
        iterator = self._gateway.stream(request, context)
        self._iterator = iterator
        async for event in iterator:
            if isinstance(event, TextChunk):
                yield TokenDelta(event.text)
            elif isinstance(event, UsageChunk):
                yield UsageReported(event.usage)
            elif isinstance(event, GatewayDone):
                yield StreamDone(event.finish_reason)

    async def aclose(self) -> None:
        if self._iterator is not None:
            await _close(self._iterator)
            self._iterator = None


class GatewayProvider:
    """``LLMProvider`` facade so existing call sites use the gateway."""

    def __init__(self, gateway: LlmGateway, route: str = "default") -> None:
        self._gateway = gateway
        self._route = route
        self.provider_name = "gateway"
        self.model_id = "gateway:" + route

    async def start_stream(self, request: LLMRequest) -> ProviderStream:
        return GatewayProviderStream(self._gateway, request, self._route)

    async def aclose(self) -> None:
        await self._gateway.aclose()


def resolve_api_key(env_name: str, injected: Mapping[str, str] | None = None) -> str | None:
    """Read a key by environment-variable name; injected values win in tests."""
    if injected and env_name in injected:
        return injected[env_name]
    value = os.environ.get(env_name)
    return value if value else None
