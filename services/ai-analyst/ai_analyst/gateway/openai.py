"""OpenAI-compatible chat adapter.

One implementation covers every provider in the registry because they all
speak the same chat-completions shape; provider differences are configuration
(base URL, header, model, capability flags, token field). Direct adapters can be
added later behind the same ``ChatAdapter`` protocol without touching the
gateway.

Nothing here logs or returns the API key, the raw request, or the upstream
error body. Responses are bounded before parsing.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable
from typing import Any

import httpx

from ai_analyst.errors import ProviderError
from ai_analyst.gateway.models import (
    ChatRequest,
    ChatResponse,
    FinishChunk,
    ProviderCapabilities,
    StreamChunk,
    TextChunk,
    ToolCallChunk,
    UsageChunk,
)
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import provider_error_category

MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_STREAM_LINE_BYTES = 256 * 1024
MAX_TOOL_CALLS = 16
MAX_TOOL_ARGUMENT_CHARS = 64 * 1024
MAX_TOOL_NAME_CHARS = 128


class OpenAiCompatibleAdapter:
    provider_name: str
    model_id: str
    capabilities: ProviderCapabilities

    def __init__(
        self,
        *,
        name: str,
        base_url: str,
        model: str,
        capabilities: ProviderCapabilities,
        api_key: Callable[[], str | None],
        extra_headers: tuple[tuple[str, str], ...] = (),
        client: httpx.AsyncClient | None = None,
        connect_timeout_seconds: float = 5.0,
        read_timeout_seconds: float = 60.0,
        write_timeout_seconds: float = 10.0,
        pool_timeout_seconds: float = 5.0,
    ) -> None:
        self.provider_name = name
        self.model_id = model
        self.capabilities = capabilities
        self._endpoint = base_url.rstrip("/") + "/chat/completions"
        self._api_key = api_key
        self._extra_headers = dict(extra_headers)
        self._owned_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(
                connect=connect_timeout_seconds,
                read=read_timeout_seconds,
                write=write_timeout_seconds,
                pool=pool_timeout_seconds,
            ),
            limits=httpx.Limits(max_connections=8, max_keepalive_connections=4),
        )

    def _headers(self) -> dict[str, str]:
        key = self._api_key()
        if not key:
            raise ProviderError("provider_auth")
        headers = {"Authorization": f"Bearer {key}", "Accept": "application/json"}
        headers.update(self._extra_headers)
        return headers

    def _payload(self, request: ChatRequest) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": request.model,
            "messages": list(request.messages),
            "temperature": request.temperature,
            request.max_tokens_field: request.max_output_tokens,
        }
        if request.stream:
            payload["stream"] = True
            if request.include_stream_usage:
                payload["stream_options"] = {"include_usage": True}
        if request.tools:
            if not self.capabilities.tools:
                raise ProviderError("provider_capability")
            payload["tools"] = list(request.tools)
            if request.tool_choice:
                payload["tool_choice"] = request.tool_choice
        if request.response_format:
            requested = str(request.response_format.get("type", ""))
            if requested == "json_schema" and not self.capabilities.json_schema:
                raise ProviderError("provider_capability")
            if requested == "json_object" and not self.capabilities.json_mode:
                raise ProviderError("provider_capability")
            payload["response_format"] = dict(request.response_format)
        if request.stop:
            payload["stop"] = list(request.stop)
        return payload

    async def complete(self, request: ChatRequest) -> ChatResponse:
        try:
            response = await self._client.post(
                self._endpoint,
                json=self._payload(request),
                headers=self._headers(),
                timeout=request.timeout_seconds,
            )
        except httpx.TimeoutException as error:
            raise ProviderError("provider_timeout") from error
        except httpx.HTTPError as error:
            raise ProviderError("provider_network") from error
        if response.status_code >= 400:
            raise ProviderError(provider_error_category(response.status_code))
        if len(response.content) > MAX_RESPONSE_BYTES:
            raise ProviderError("provider_protocol")
        try:
            payload = response.json()
        except ValueError as error:
            raise ProviderError("provider_protocol") from error
        if not isinstance(payload, dict):
            raise ProviderError("provider_protocol")
        if payload.get("error"):
            raise ProviderError("provider_upstream")
        choices = payload.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ProviderError("provider_protocol")
        choice = choices[0]
        if not isinstance(choice, dict):
            raise ProviderError("provider_protocol")
        message = choice.get("message") or {}
        if not isinstance(message, dict):
            raise ProviderError("provider_protocol")
        content = message.get("content")
        if content is not None and not isinstance(content, str):
            raise ProviderError("provider_protocol")
        text = content or ""
        tool_calls = _parse_tool_calls(message.get("tool_calls"))
        finish_reason = choice.get("finish_reason")
        return ChatResponse(
            text=text,
            tool_calls=tool_calls,
            finish_reason=finish_reason if isinstance(finish_reason, str) else "stop",
            usage=_parse_usage(payload.get("usage")),
        )

    async def stream(self, request: ChatRequest) -> AsyncIterator[StreamChunk]:
        if not self.capabilities.streaming:
            raise ProviderError("provider_capability")
        streaming = ChatRequest(
            model=request.model,
            messages=request.messages,
            max_output_tokens=request.max_output_tokens,
            temperature=request.temperature,
            tools=request.tools,
            tool_choice=request.tool_choice,
            response_format=request.response_format,
            stop=request.stop,
            stream=True,
            timeout_seconds=request.timeout_seconds,
            max_tokens_field=request.max_tokens_field,
            include_stream_usage=request.include_stream_usage,
        )
        context_manager = self._client.stream(
            "POST",
            self._endpoint,
            json=self._payload(streaming),
            headers=self._headers(),
            timeout=request.timeout_seconds,
        )
        try:
            response = await context_manager.__aenter__()
        except httpx.TimeoutException as error:
            raise ProviderError("provider_timeout") from error
        except httpx.HTTPError as error:
            raise ProviderError("provider_network") from error
        try:
            if response.status_code >= 400:
                raise ProviderError(provider_error_category(response.status_code))
            partial_tools: dict[int, dict[str, str]] = {}
            finish_reason = "stop"
            async for line in response.aiter_lines():
                if len(line) > MAX_STREAM_LINE_BYTES:
                    raise ProviderError("provider_protocol")
                if not line or line.startswith(":"):
                    continue
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    payload = json.loads(data)
                except json.JSONDecodeError as error:
                    raise ProviderError("provider_protocol") from error
                if not isinstance(payload, dict):
                    raise ProviderError("provider_protocol")
                if payload.get("error"):
                    raise ProviderError("provider_upstream")
                for choice in payload.get("choices") or []:
                    if not isinstance(choice, dict):
                        continue
                    delta = choice.get("delta") or {}
                    if not isinstance(delta, dict):
                        continue
                    content = delta.get("content")
                    if isinstance(content, str) and content:
                        yield TextChunk(content)
                    _accumulate_tool_calls(partial_tools, delta.get("tool_calls"))
                    choice_finish = choice.get("finish_reason")
                    if isinstance(choice_finish, str) and choice_finish:
                        finish_reason = choice_finish
                usage = payload.get("usage")
                if isinstance(usage, dict):
                    yield UsageChunk(_parse_usage(usage))
            if partial_tools:
                yield ToolCallChunk(_finalize_tool_calls(partial_tools))
            yield FinishChunk(finish_reason)
        except httpx.TimeoutException as error:
            raise ProviderError("provider_timeout") from error
        except httpx.HTTPError as error:
            raise ProviderError("provider_network") from error
        finally:
            await response.aclose()
            await context_manager.__aexit__(None, None, None)

    async def aclose(self) -> None:
        if self._owned_client:
            await self._client.aclose()


def _parse_usage(value: object) -> ProviderUsage:
    if not isinstance(value, dict):
        return ProviderUsage()
    return ProviderUsage(
        input_tokens=_optional_int(value.get("prompt_tokens")),
        output_tokens=_optional_int(value.get("completion_tokens")),
        total_tokens=_optional_int(value.get("total_tokens")),
    )


def _optional_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _parse_tool_calls(value: object) -> tuple[dict[str, object], ...]:
    if not isinstance(value, list):
        return ()
    calls: list[dict[str, object]] = []
    for entry in value[:MAX_TOOL_CALLS]:
        if not isinstance(entry, dict):
            raise ProviderError("provider_protocol")
        function = entry.get("function")
        if not isinstance(function, dict):
            raise ProviderError("provider_protocol")
        name = function.get("name")
        arguments = function.get("arguments")
        if not isinstance(name, str) or not name or len(name) > MAX_TOOL_NAME_CHARS:
            raise ProviderError("provider_protocol")
        if isinstance(arguments, str):
            if len(arguments) > MAX_TOOL_ARGUMENT_CHARS:
                raise ProviderError("provider_protocol")
            try:
                parsed = json.loads(arguments) if arguments else {}
            except json.JSONDecodeError as error:
                raise ProviderError("provider_protocol") from error
        elif isinstance(arguments, dict):
            parsed = arguments
        else:
            raise ProviderError("provider_protocol")
        calls.append({
            "id": str(entry.get("id", ""))[:128],
            "type": "function",
            "function": {"name": name, "arguments": parsed},
        })
    return tuple(calls)


def _accumulate_tool_calls(
    partial: dict[int, dict[str, str]], value: object
) -> None:
    if not isinstance(value, list):
        return
    for entry in value:
        if not isinstance(entry, dict):
            continue
        index = entry.get("index", 0)
        if not isinstance(index, int) or index < 0 or index >= MAX_TOOL_CALLS:
            continue
        slot = partial.setdefault(index, {"id": "", "name": "", "arguments": ""})
        identifier = entry.get("id")
        if isinstance(identifier, str):
            slot["id"] = (slot["id"] + identifier)[:128]
        function = entry.get("function")
        if isinstance(function, dict):
            name = function.get("name")
            if isinstance(name, str):
                slot["name"] = (slot["name"] + name)[:MAX_TOOL_NAME_CHARS]
            arguments = function.get("arguments")
            if isinstance(arguments, str):
                slot["arguments"] = (slot["arguments"] + arguments)[:MAX_TOOL_ARGUMENT_CHARS]


def _finalize_tool_calls(
    partial: dict[int, dict[str, str]]
) -> tuple[dict[str, object], ...]:
    calls: list[dict[str, object]] = []
    for index in sorted(partial):
        slot = partial[index]
        if not slot["name"]:
            continue
        try:
            parsed = json.loads(slot["arguments"]) if slot["arguments"] else {}
        except json.JSONDecodeError:
            parsed = {"_unparsed": slot["arguments"]}
        calls.append({
            "id": slot["id"] or f"call-{index}",
            "type": "function",
            "function": {"name": slot["name"], "arguments": parsed},
        })
    return tuple(calls)
