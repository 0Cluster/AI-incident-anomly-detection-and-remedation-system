import json

import httpx
import pytest
from pydantic import SecretStr

from ai_analyst.errors import ProviderError
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import (
    LLMRequest,
    StreamDone,
    TokenDelta,
    UsageReported,
)
from ai_analyst.providers.mock import MockProvider
from ai_analyst.providers.openai_compatible import OpenAICompatibleProvider


def request() -> LLMRequest:
    return LLMRequest(
        messages=({"role": "user", "content": "hello"},),
        max_output_tokens=32,
        temperature=0.0,
        request_id="req-test",
    )


@pytest.mark.asyncio
async def test_mock_provider_is_deterministic_and_streams_usage() -> None:
    provider = MockProvider(
        response_text="Grounded answer [S1].",
        usage=ProviderUsage(input_tokens=10, output_tokens=4, total_tokens=14),
    )
    stream = await provider.start_stream(request())
    events = [event async for event in stream.events()]
    assert [event.text for event in events if isinstance(event, TokenDelta)] == [
        "Grounded ",
        "answer ",
        "[S1].",
    ]
    assert any(isinstance(event, UsageReported) for event in events)
    assert isinstance(events[-1], StreamDone)
    assert events[-1].finish_reason == "stop"


@pytest.mark.asyncio
async def test_mock_provider_fails_before_headers() -> None:
    provider = MockProvider(fail_before_headers=True)
    with pytest.raises(ProviderError) as error:
        await provider.start_stream(request())
    assert error.value.category == "mock_before_headers"


@pytest.mark.asyncio
async def test_openai_compatible_provider_parses_sse_tokens_usage_and_done() -> None:
    seen: list[dict[str, object]] = []

    def handler(http_request: httpx.Request) -> httpx.Response:
        assert http_request.headers["authorization"] == "Bearer secret"
        seen.append(json.loads(http_request.content))
        body = (
            b'data: {"choices":[{"delta":{"content":"Hello "},"finish_reason":null}]}\n\n'
            b'data: {"choices":[{"delta":{"content":"world"},"finish_reason":null}]}\n\n'
            b'data: {"choices":[{"delta":{},"finish_reason":"stop"}],'
            b'"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}\n\n'
            b"data: [DONE]\n\n"
        )
        return httpx.Response(
            200,
            content=body,
            headers={"content-type": "text/event-stream"},
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        base_url="https://provider.example/v1",
        api_key=SecretStr("secret"),
        model_id="hosted-model",
        client=client,
    )
    stream = await provider.start_stream(request())
    events = [event async for event in stream.events()]
    assert [event.text for event in events if isinstance(event, TokenDelta)] == [
        "Hello ",
        "world",
    ]
    usage = next(event.usage for event in events if isinstance(event, UsageReported))
    assert usage.total_tokens == 12
    assert isinstance(events[-1], StreamDone)
    assert events[-1].finish_reason == "stop"
    assert seen[0]["model"] == "hosted-model"
    assert seen[0]["stream"] is True
    assert seen[0]["max_tokens"] == 32
    await provider.aclose()


@pytest.mark.asyncio
async def test_openai_compatible_provider_maps_auth_error_before_headers() -> None:
    def handler(http_request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": "bad key"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        base_url="https://provider.example/v1",
        api_key=SecretStr("secret"),
        model_id="hosted-model",
        client=client,
    )
    with pytest.raises(ProviderError) as error:
        await provider.start_stream(request())
    assert error.value.category == "provider_auth"
    await provider.aclose()


@pytest.mark.asyncio
async def test_openai_compatible_provider_maps_rate_limit() -> None:
    def handler(http_request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, json={"error": "slow down"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        base_url="https://provider.example/v1",
        api_key=SecretStr("secret"),
        model_id="hosted-model",
        client=client,
    )
    with pytest.raises(ProviderError) as error:
        await provider.start_stream(request())
    assert error.value.category == "provider_rate_limit"
    await provider.aclose()


@pytest.mark.asyncio
async def test_openai_compatible_provider_rejects_malformed_stream_data() -> None:
    def handler(http_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"data: not-json\n\n",
            headers={"content-type": "text/event-stream"},
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        base_url="https://provider.example/v1",
        api_key=SecretStr("secret"),
        model_id="hosted-model",
        client=client,
    )
    stream = await provider.start_stream(request())
    with pytest.raises(ProviderError) as error:
        [event async for event in stream.events()]
    assert error.value.category == "provider_protocol"
    await provider.aclose()
