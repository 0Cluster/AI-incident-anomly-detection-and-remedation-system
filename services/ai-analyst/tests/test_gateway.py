"""Gateway tests against a local OpenAI-compatible stub server.

The stub is a threaded stdlib HTTP server. No test reaches a real provider; the
optional live test is in tests/integration/test_live_provider.py.
"""

from __future__ import annotations

import json
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from ai_analyst.errors import ProviderError, QuotaExceeded
from ai_analyst.gateway.circuit import CircuitState, ProviderHealthRegistry
from ai_analyst.gateway.gateway import (
    GatewayDone,
    LlmGateway,
    ProviderSelected,
    validate_structured_output,
)
from ai_analyst.gateway.models import (
    GatewayContext,
    GatewayRequest,
    ProviderCapabilities,
    ProviderConfig,
    TextChunk,
    UsageChunk,
)
from ai_analyst.gateway.openai import OpenAiCompatibleAdapter
from ai_analyst.gateway.registry import (
    ProviderRegistry,
    parse_providers,
    parse_routes,
)
from ai_analyst.gateway.usage import UsageLedger
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import LLMRequest, StreamDone, TokenDelta, UsageReported

KEY_ENV = "AI_ANALYST_TEST_PROVIDER_KEY"
SECRET = "sk-test-secret-value"


class StubResponse:
    def __init__(
        self,
        status: int = 200,
        body: bytes = b"{}",
        content_type: str = "application/json",
        chunks: list[bytes] | None = None,
        delay: float = 0.0,
    ) -> None:
        self.status = status
        self.body = body
        self.content_type = content_type
        self.chunks = chunks
        self.delay = delay


class StubState:
    def __init__(self) -> None:
        self.responses: deque[StubResponse] = deque()
        self.requests: list[dict[str, Any]] = []
        self.lock = threading.Lock()

    def enqueue(self, response: StubResponse) -> None:
        with self.lock:
            self.responses.append(response)

    def next_request(self) -> dict[str, Any] | None:
        with self.lock:
            return self.requests[-1] if self.requests else None


class StubHandler(BaseHTTPRequestHandler):
    state: StubState

    def do_POST(self) -> None:  # noqa: N802 - stdlib handler name
        length = int(self.headers.get("content-length", "0"))
        raw = self.rfile.read(length)
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"_raw": raw.decode("utf-8", "replace")}
        with self.state.lock:
            self.state.requests.append(
                {
                    "path": self.path,
                    "headers": {
                        key.lower(): value for key, value in self.headers.items()
                    },
                    "body": body,
                }
            )
            response = self.state.responses.popleft() if self.state.responses else StubResponse(500)
        if response.delay:
            time.sleep(response.delay)
        try:
            if response.chunks is not None:
                self.send_response(response.status)
                self.send_header("content-type", response.content_type)
                self.end_headers()
                for chunk in response.chunks:
                    self.wfile.write(chunk)
                    self.wfile.flush()
            else:
                self.send_response(response.status)
                self.send_header("content-type", response.content_type)
                self.send_header("content-length", str(len(response.body)))
                self.end_headers()
                self.wfile.write(response.body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args: Any) -> None:
        return


@pytest.fixture()
def stub() -> Any:
    state = StubState()
    handler = type("BoundStubHandler", (StubHandler,), {"state": state})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state.base_url = f"http://127.0.0.1:{server.server_address[1]}/v1"
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture(autouse=True)
def provider_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(KEY_ENV, SECRET)


def provider(
    name: str = "stub",
    *,
    capabilities: ProviderCapabilities | None = None,
    pricing: bool = True,
    timeout: float = 5.0,
) -> ProviderConfig:
    return ProviderConfig(
        name=name,
        base_url="http://127.0.0.1:1/v1",
        model=f"model-{name}",
        api_key_env=KEY_ENV,
        capabilities=capabilities
        or ProviderCapabilities(
            streaming=True, tools=True, json_mode=True, json_schema=True, usage=True
        ),
        timeout_seconds=timeout,
        input_price_per_million=0.15 if pricing else None,
        output_price_per_million=0.6 if pricing else None,
    )


def make_gateway(
    stub: StubState,
    providers: list[ProviderConfig] | None = None,
    routes: dict[str, Any] | None = None,
    *,
    ledger: UsageLedger | None = None,
    health: ProviderHealthRegistry | None = None,
    max_attempts: int = 2,
    clock: Any = None,
    sleep: Any = None,
) -> LlmGateway:
    providers = providers or [provider()]
    for entry in providers:
        entry_replaced = ProviderConfig(
            name=entry.name,
            base_url=stub.base_url,
            model=entry.model,
            api_key_env=entry.api_key_env,
            capabilities=entry.capabilities,
            timeout_seconds=entry.timeout_seconds,
            input_price_per_million=entry.input_price_per_million,
            output_price_per_million=entry.output_price_per_million,
        )
        providers[providers.index(entry)] = entry_replaced
    registry = ProviderRegistry({entry.name: entry for entry in providers})
    routes = parse_routes(
        json.dumps(routes or {"default": [entry.name for entry in providers]}), registry
    )
    import os

    adapters = {}
    for name in registry.names():
        entry = registry.get(name)
        adapters[name] = OpenAiCompatibleAdapter(
            name=name,
            base_url=stub.base_url,
            model=entry.model,
            capabilities=entry.capabilities,
            api_key=lambda env=entry.api_key_env: os.environ.get(env),
        )
    return LlmGateway(
        registry,
        routes,
        adapters,
        health=health or ProviderHealthRegistry(),
        ledger=ledger or UsageLedger(),
        max_attempts=max_attempts,
        backoff_base_seconds=0.001,
        backoff_max_seconds=0.005,
        jitter=lambda: 0.0,
        sleep=sleep or (lambda _seconds: _noop()),
        clock=clock or time.monotonic,
    )


async def _noop() -> None:
    return None


def chat_body(
    content: str = "hello",
    *,
    finish: str = "stop",
    tool_calls: list[dict[str, Any]] | None = None,
    usage: dict[str, int] | None = None,
) -> bytes:
    message: dict[str, Any] = {"role": "assistant", "content": content}
    if tool_calls is not None:
        message["tool_calls"] = tool_calls
    return json.dumps(
        {
            "id": "chatcmpl-1",
            "object": "chat.completion",
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
            "usage": usage
            if usage is not None
            else {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14},
        }
    ).encode()


def request(**overrides: Any) -> GatewayRequest:
    values: dict[str, Any] = {
        "messages": ({"role": "user", "content": "hello"},),
        "max_output_tokens": 32,
        "temperature": 0.0,
        "estimated_input_tokens": 5,
    }
    values.update(overrides)
    return GatewayRequest(**values)


def context(tenant: str = "tenant-a", route: str = "default") -> GatewayContext:
    return GatewayContext(tenant_id=tenant, request_id="req-1", route=route)


@pytest.mark.asyncio
async def test_chat_completion_records_identity_usage_and_cost(stub: StubState) -> None:
    stub.enqueue(StubResponse(body=chat_body("hello world")))
    gateway = make_gateway(stub)
    result = await gateway.complete(request(), context())

    assert result.text == "hello world"
    assert result.provider == "stub"
    assert result.model == "model-stub"
    assert result.finish_reason == "stop"
    assert result.usage.total_tokens == 14
    # 10 input tokens at 0.15/M + 4 output at 0.6/M
    assert result.cost_usd == pytest.approx((10 / 1e6) * 0.15 + (4 / 1e6) * 0.6)
    assert result.fallbacks == ()
    identity = result.identity()
    assert identity["provider"] == "stub"
    assert SECRET not in json.dumps(identity)

    request_seen = stub.next_request()
    assert request_seen is not None
    assert request_seen["headers"]["authorization"] == f"Bearer {SECRET}"
    assert request_seen["body"]["model"] == "model-stub"
    assert request_seen["body"]["max_tokens"] == 32
    assert "stream" not in request_seen["body"]

    summary = gateway.ledger.summary("tenant-a")
    assert summary["requests"] == 1
    assert summary["total_tokens"] == 14
    assert summary["by_provider"] == {"stub": 1}
    assert gateway.ledger.summary("tenant-b")["requests"] == 0


@pytest.mark.asyncio
async def test_streaming_yields_selected_text_usage_and_done(stub: StubState) -> None:
    chunks = [
        b'data: {"choices":[{"delta":{"content":"Hel"},"finish_reason":null}]}\n\n',
        b'data: {"choices":[{"delta":{"content":"lo"},"finish_reason":null}]}\n\n',
        b'data: {"choices":[{"delta":{},"finish_reason":"stop"}],'
        b'"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}\n\n',
        b"data: [DONE]\n\n",
    ]
    stub.enqueue(StubResponse(chunks=chunks, content_type="text/event-stream"))
    gateway = make_gateway(stub)
    events = [event async for event in gateway.stream(request(), context())]

    assert isinstance(events[0], ProviderSelected)
    assert events[0].provider == "stub"
    assert "".join(event.text for event in events if isinstance(event, TextChunk)) == "Hello"
    usage = next(event for event in events if isinstance(event, UsageChunk))
    assert usage.usage.total_tokens == 5
    done = events[-1]
    assert isinstance(done, GatewayDone)
    assert done.finish_reason == "stop"
    assert done.provider == "stub"

    # The legacy LLMProvider protocol goes through the same gateway.
    stream = await gateway.provider().start_stream(
        LLMRequest(
            messages=({"role": "user", "content": "hello"},),
            max_output_tokens=16,
            temperature=0.0,
            request_id="req-legacy",
            tenant_id="tenant-a",
        )
    )
    stub.enqueue(StubResponse(chunks=chunks, content_type="text/event-stream"))
    legacy = [event async for event in stream.events()]
    assert [event.text for event in legacy if isinstance(event, TokenDelta)] == ["Hel", "lo"]
    assert any(isinstance(event, UsageReported) for event in legacy)
    assert isinstance(legacy[-1], StreamDone)
    await stream.aclose()


@pytest.mark.asyncio
async def test_tool_calling_is_parsed_bounded_and_never_executed(stub: StubState) -> None:
    calls = [
        {
            "id": f"call-{index}",
            "type": "function",
            "function": {"name": "inspect_host", "arguments": json.dumps({"index": index})},
        }
        for index in range(20)
    ]
    stub.enqueue(StubResponse(body=chat_body("", finish="tool_calls", tool_calls=calls)))
    gateway = make_gateway(stub)
    result = await gateway.complete(
        request(
            tools=(
                {
                    "type": "function",
                    "function": {"name": "inspect_host", "parameters": {"type": "object"}},
                },
            )
        ),
        context(),
    )
    # Bounded: at most 16 tool calls are parsed.
    assert len(result.tool_calls) == 16
    assert result.tool_calls[0]["function"]["arguments"] == {"index": 0}
    # The gateway returns calls; it has no execution capability.
    assert not hasattr(gateway, "execute_tool")

    malformed = [
        {
            "id": "call-1",
            "type": "function",
            "function": {"name": "inspect_host", "arguments": "{not json"},
        }
    ]
    stub.enqueue(StubResponse(body=chat_body("", tool_calls=malformed)))
    with pytest.raises(ProviderError) as error:
        await gateway.complete(request(), context())
    assert error.value.category == "provider_protocol"


@pytest.mark.asyncio
async def test_structured_output_is_sent_and_validated(stub: StubState) -> None:
    schema = {
        "type": "object",
        "required": ["severity"],
        "properties": {"severity": {"enum": ["low", "high"]}},
        "additionalProperties": False,
    }
    response_format = {
        "type": "json_schema",
        "json_schema": {"name": "triage", "schema": schema},
    }
    stub.enqueue(StubResponse(body=chat_body('{"severity":"high"}')))
    gateway = make_gateway(stub)
    result = await gateway.complete(request(response_format=response_format), context())
    assert json.loads(result.text) == {"severity": "high"}
    seen = stub.next_request()
    assert seen is not None
    assert seen["body"]["response_format"]["type"] == "json_schema"

    # A provider that ignores the schema is rejected, not trusted.
    stub.enqueue(StubResponse(body=chat_body('{"severity":"unknown"}')))
    with pytest.raises(ProviderError) as error:
        await gateway.complete(request(response_format=response_format), context())
    assert error.value.category == "provider_protocol"

    stub.enqueue(StubResponse(body=chat_body("not json")))
    with pytest.raises(ProviderError):
        await gateway.complete(request(response_format=response_format), context())

    # Capability is checked before any request is sent.
    limited = make_gateway(
        stub,
        providers=[provider(capabilities=ProviderCapabilities(streaming=True))],
    )
    before = len(stub.requests)
    with pytest.raises(ProviderError) as error:
        await limited.complete(request(response_format=response_format), context())
    assert error.value.category == "provider_unavailable"
    assert len(stub.requests) == before


def test_structured_output_validator_is_strict() -> None:
    schema = {
        "type": "object",
        "required": ["a"],
        "properties": {"a": {"type": "integer"}},
    }
    request_with = request(
        response_format={"type": "json_schema", "json_schema": {"schema": schema}}
    )
    validate_structured_output(request_with, '{"a": 1}')
    for bad in ["", "[]", '{"a": "x"}', "not json"]:
        with pytest.raises(ProviderError):
            validate_structured_output(request_with, bad)
    validate_structured_output(request(response_format={"type": "json_object"}), '{"x": 1}')
    with pytest.raises(ProviderError):
        validate_structured_output(request(response_format={"type": "json_object"}), "[1]")


@pytest.mark.asyncio
async def test_malformed_responses_are_rejected(stub: StubState) -> None:
    gateway = make_gateway(stub, max_attempts=1)
    for body in [
        b"not json",
        b"[]",
        b'{"choices": []}',
        b'{"choices": [{"message": {"content": 5}}]}',
        b'{"error": {"message": "upstream failed"}}',
    ]:
        stub.enqueue(StubResponse(body=body))
        with pytest.raises(ProviderError) as error:
            await gateway.complete(request(), context())
        assert error.value.category in {"provider_protocol", "provider_upstream"}


@pytest.mark.asyncio
async def test_timeout_is_mapped_and_bounded(stub: StubState) -> None:
    stub.enqueue(StubResponse(body=chat_body(), delay=0.6))
    gateway = make_gateway(stub, max_attempts=1)
    started = time.monotonic()
    with pytest.raises(ProviderError) as error:
        await gateway.complete(request(timeout_seconds=0.1), context())
    assert error.value.category == "provider_timeout"
    assert time.monotonic() - started < 0.55


@pytest.mark.asyncio
async def test_rate_limit_and_server_errors_are_retried_within_bounds(
    stub: StubState,
) -> None:
    stub.enqueue(StubResponse(status=429, body=b'{"error":"slow"}'))
    stub.enqueue(StubResponse(status=500, body=b"oops", content_type="text/plain"))
    stub.enqueue(StubResponse(body=chat_body("recovered")))
    gateway = make_gateway(stub, max_attempts=3)
    result = await gateway.complete(request(), context())
    assert result.text == "recovered"
    assert len(stub.requests) == 3

    stub.enqueue(StubResponse(status=503))
    stub.enqueue(StubResponse(status=503))
    gateway = make_gateway(stub, max_attempts=2)
    with pytest.raises(ProviderError) as error:
        await gateway.complete(request(), context())
    assert error.value.category == "provider_upstream"
    assert len(stub.requests) == 5


@pytest.mark.asyncio
async def test_invalid_credentials_are_not_retried_and_fall_back(stub: StubState) -> None:
    first = provider("primary")
    second = provider("backup")
    stub.enqueue(StubResponse(status=401, body=b'{"error":"bad key"}'))
    stub.enqueue(StubResponse(body=chat_body("from backup")))
    gateway = make_gateway(stub, [first, second], max_attempts=3)
    result = await gateway.complete(request(), context())

    assert result.provider == "backup"
    assert result.fallbacks == (
        result.fallbacks[0],
    )
    fallback = result.fallbacks[0]
    assert fallback.from_provider == "primary"
    assert fallback.to_provider == "backup"
    assert fallback.reason == "provider_auth"
    assert fallback.attempts == 1
    # The auth failure was not retried.
    assert len(stub.requests) == 2
    assert gateway.health.snapshot(time.monotonic())["primary"]["failures"] == 1


@pytest.mark.asyncio
async def test_circuit_opens_skips_the_provider_and_recovers(stub: StubState) -> None:
    now = [100.0]
    health = ProviderHealthRegistry(failure_threshold=1, cooldown_seconds=10.0)
    first = provider("primary")
    second = provider("backup")
    gateway = make_gateway(
        stub,
        [first, second],
        max_attempts=1,
        health=health,
        clock=lambda: now[0],
    )
    # The first failure opens the breaker and falls back in the same call.
    stub.enqueue(StubResponse(status=500))
    stub.enqueue(StubResponse(body=chat_body("backup")))
    result = await gateway.complete(request(), context())
    assert result.provider == "backup"
    assert result.fallbacks[0].reason == "provider_upstream"
    assert health.breaker("primary").state(now[0]) is CircuitState.OPEN

    # While open, the provider is skipped without being contacted.
    stub.enqueue(StubResponse(body=chat_body("backup again")))
    result = await gateway.complete(request(), context())
    assert result.provider == "backup"
    assert result.fallbacks[0].reason == "circuit_open"
    assert len(stub.requests) == 3

    # After the cooldown one probe is allowed; success closes the breaker.
    now[0] += 11.0
    assert health.breaker("primary").state(now[0]) is CircuitState.HALF_OPEN
    stub.enqueue(StubResponse(body=chat_body("primary again")))
    result = await gateway.complete(request(), context())
    assert result.provider == "primary"
    assert result.fallbacks == ()
    assert health.breaker("primary").state(now[0]) is CircuitState.CLOSED


@pytest.mark.asyncio
async def test_budgets_are_enforced_per_request_and_per_tenant(stub: StubState) -> None:
    ledger = UsageLedger(tenant_token_budget=100)
    gateway = make_gateway(stub, ledger=ledger)
    stub.enqueue(
        StubResponse(
            body=chat_body(
                usage={"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14}
            )
        )
    )
    await gateway.complete(request(), context())
    assert ledger.remaining_tokens("tenant-a") == 86

    # A call whose estimate exceeds the remaining tenant budget is refused
    # before any HTTP request.
    before = len(stub.requests)
    with pytest.raises(QuotaExceeded):
        await gateway.complete(request(max_output_tokens=100), context())
    assert len(stub.requests) == before

    # Per-request token budget.
    with pytest.raises(ProviderError) as error:
        await gateway.complete(
            request(max_output_tokens=100),
            GatewayContext(tenant_id="tenant-b", request_id="r", token_budget=10),
        )
    assert error.value.category == "provider_budget"


def test_registry_and_routes_are_validated_and_secrets_stay_out() -> None:
    providers = parse_providers(
        json.dumps(
            [
                {
                    "name": "openrouter",
                    "preset": "openrouter",
                    "model": "vendor/model",
                    "api_key_env": "OPENROUTER_API_KEY",
                },
                {
                    "name": "local",
                    "base_url": "http://127.0.0.1:8080/v1",
                    "model": "local-model",
                    "api_key_env": "LOCAL_KEY",
                    "capabilities": {"tools": False},
                    "input_price_per_million": 0.1,
                    "output_price_per_million": 0.2,
                },
            ]
        )
    )
    assert set(providers) == {"openrouter", "local"}
    assert providers["openrouter"].base_url == "https://openrouter.ai/api/v1"
    assert providers["openrouter"].capabilities.json_schema is False
    assert providers["local"].capabilities.tools is False
    registry = ProviderRegistry(providers)
    routes = parse_routes(json.dumps({"default": ["openrouter", "local"]}), registry)
    assert routes["default"].providers == ("openrouter", "local")
    redacted = json.dumps(registry.redacted())
    assert "OPENROUTER_API_KEY" in redacted
    assert SECRET not in redacted
    assert "api_key" not in redacted.replace("api_key_env", "")

    for bad in [
        "not json",
        "[]",
        json.dumps([{"name": "x", "model": "m", "api_key_env": "K"}]),
        json.dumps([
            {"name": "x", "base_url": "ftp://x", "model": "m", "api_key_env": "K"},
        ]),
        json.dumps([
            {"name": "x", "base_url": "http://x", "model": "m", "api_key_env": "K",
             "capabilities": {"teleport": True}},
        ]),
    ]:
        with pytest.raises(ValueError):
            parse_providers(bad)

    with pytest.raises(ValueError):
        parse_routes(json.dumps({"default": ["missing"]}), registry)
    with pytest.raises(ValueError):
        parse_routes(json.dumps({"tool": ["openrouter"]}), registry)


def test_provider_config_redacts_and_estimates_cost() -> None:
    config = provider()
    redacted = json.dumps(config.redacted())
    assert SECRET not in redacted
    assert config.api_key_env in redacted
    assert config.estimate_cost(
        ProviderUsage(input_tokens=1_000_000, output_tokens=0)
    ) == pytest.approx(0.15)
    assert provider(pricing=False).estimate_cost(ProviderUsage(input_tokens=10)) is None
    with pytest.raises(ValueError):
        ProviderConfig(
            name="bad name",
            base_url="http://x",
            model="m",
            api_key_env="K",
        )


@pytest.mark.asyncio
async def test_runtime_route_selection_picks_the_configured_provider(stub: StubState) -> None:
    primary = provider("primary")
    fast = provider("fast")
    gateway = make_gateway(
        stub,
        [primary, fast],
        routes={"default": ["primary"], "fast": ["fast"]},
    )
    stub.enqueue(StubResponse(body=chat_body("default answer")))
    default = await gateway.complete(request(), context())
    assert default.provider == "primary"

    stub.enqueue(StubResponse(body=chat_body("fast answer")))
    chosen = await gateway.complete(request(), context(route="fast"))
    assert chosen.provider == "fast"
    assert chosen.text == "fast answer"

    with pytest.raises(ProviderError):
        await gateway.complete(request(), context(route="missing"))


@pytest.mark.asyncio
async def test_streaming_falls_back_only_before_the_first_token(stub: StubState) -> None:
    primary = provider("primary")
    backup = provider("backup")
    gateway = make_gateway(stub, [primary, backup], max_attempts=1)

    # Failure before any chunk: the next provider serves the stream.
    stub.enqueue(StubResponse(status=503))
    stub.enqueue(
        StubResponse(
            chunks=[b'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}\n\n'],
            content_type="text/event-stream",
        )
    )
    events = [event async for event in gateway.stream(request(), context())]
    selected = [event for event in events if isinstance(event, ProviderSelected)]
    assert selected[0].provider == "backup"
    done = events[-1]
    assert isinstance(done, GatewayDone)
    assert done.fallbacks[0].reason == "provider_upstream"

    # Failure after a token is surfaced, never retried into duplicate output.
    stub.enqueue(
        StubResponse(
            chunks=[
                b'data: {"choices":[{"delta":{"content":"partial"},"finish_reason":null}]}\n\n',
                b"data: {broken}\n\n",
            ],
            content_type="text/event-stream",
        )
    )
    with pytest.raises(ProviderError):
        _ = [event async for event in gateway.stream(request(), context())]


@pytest.mark.asyncio
async def test_cancellation_propagates(stub: StubState) -> None:
    import asyncio

    stub.enqueue(StubResponse(body=chat_body(), delay=0.5))
    gateway = make_gateway(stub, max_attempts=1)
    task = asyncio.create_task(gateway.complete(request(), context()))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
