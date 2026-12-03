"""OpenAI-compatible hosted provider adapter.

The adapter speaks the documented OpenAI-compatible chat-completions streaming
shape. It is usable with OpenAI or Groq when the base URL, model, and API key
are configured. Provider-specific SDK objects never leave this module.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from typing import Any

import httpx
from pydantic import SecretStr

from ai_analyst.errors import ProviderError
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import (
    LLMRequest,
    ProviderEvent,
    ProviderStream,
    StreamDone,
    TokenDelta,
    UsageReported,
    provider_error_category,
)


class OpenAICompatibleStream:
    def __init__(self, response: httpx.Response, context_manager: Any) -> None:
        self._response = response
        self._context_manager = context_manager
        self._closed = False

    async def events(self) -> AsyncIterator[ProviderEvent]:
        finish_reason = "stop"
        try:
            async for line in self._response.aiter_lines():
                if not line or line.startswith(":"):
                    continue
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    break
                try:
                    payload = json.loads(data)
                except json.JSONDecodeError as exc:
                    raise ProviderError("provider_protocol") from exc
                if not isinstance(payload, dict):
                    raise ProviderError("provider_protocol")
                if payload.get("error"):
                    raise ProviderError("provider_upstream")
                for choice in payload.get("choices") or []:
                    if not isinstance(choice, dict):
                        continue
                    delta = choice.get("delta") or {}
                    content = delta.get("content") if isinstance(delta, dict) else None
                    if isinstance(content, str) and content:
                        yield TokenDelta(content)
                    choice_finish = choice.get("finish_reason")
                    if isinstance(choice_finish, str) and choice_finish:
                        finish_reason = choice_finish
                usage = payload.get("usage")
                if isinstance(usage, dict):
                    yield UsageReported(
                        ProviderUsage(
                            input_tokens=_optional_int(usage.get("prompt_tokens")),
                            output_tokens=_optional_int(usage.get("completion_tokens")),
                            total_tokens=_optional_int(usage.get("total_tokens")),
                        )
                    )
            yield StreamDone(finish_reason)
        except httpx.TimeoutException as exc:
            raise ProviderError("provider_timeout") from exc
        except httpx.HTTPError as exc:
            raise ProviderError("provider_network") from exc
        finally:
            await self.aclose()

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await self._response.aclose()
        finally:
            await self._context_manager.__aexit__(None, None, None)


def _optional_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value >= 0:
        return value
    return None


class OpenAICompatibleProvider:
    provider_name = "openai_compatible"

    def __init__(
        self,
        *,
        base_url: str,
        api_key: SecretStr,
        model_id: str,
        max_tokens_field: str = "max_tokens",
        include_usage: bool = True,
        connect_timeout_seconds: float = 5.0,
        read_timeout_seconds: float = 60.0,
        write_timeout_seconds: float = 10.0,
        pool_timeout_seconds: float = 5.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.model_id = model_id
        self._endpoint = base_url.rstrip("/") + "/chat/completions"
        self._max_tokens_field = max_tokens_field
        self._include_usage = include_usage
        self._headers = {"Authorization": f"Bearer {api_key.get_secret_value()}"}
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

    async def start_stream(self, request: LLMRequest) -> ProviderStream:
        payload: dict[str, Any] = {
            "model": self.model_id,
            "messages": list(request.messages),
            "stream": True,
            "temperature": request.temperature,
            self._max_tokens_field: request.max_output_tokens,
        }
        if self._include_usage:
            payload["stream_options"] = {"include_usage": True}
        context_manager = self._client.stream(
            "POST", self._endpoint, json=payload, headers=self._headers
        )
        try:
            response = await context_manager.__aenter__()
        except httpx.TimeoutException as exc:
            raise ProviderError("provider_timeout") from exc
        except httpx.HTTPError as exc:
            raise ProviderError("provider_network") from exc
        if response.status_code >= 400:
            await response.aclose()
            await context_manager.__aexit__(None, None, None)
            raise ProviderError(provider_error_category(response.status_code))
        return OpenAICompatibleStream(response, context_manager)

    async def aclose(self) -> None:
        if self._owned_client:
            await self._client.aclose()
