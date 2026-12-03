"""Deterministic, offline mock provider used by tests and local demos."""

from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator

from ai_analyst.errors import ProviderError
from ai_analyst.models import ProviderUsage
from ai_analyst.providers.base import (
    LLMRequest,
    ProviderEvent,
    ProviderStream,
    StreamDone,
    TokenDelta,
    UsageReported,
)

_DEFAULT_RESPONSE = (
    "Based on the retrieved runbook evidence [S1], start with the documented "
    "safe diagnostic step. The evidence does not establish a root cause, so "
    "verify the current service state before changing anything."
)


class MockStream:
    def __init__(
        self,
        *,
        tokens: list[str],
        usage: ProviderUsage | None,
        fail_after_tokens: int | None,
        delay_seconds: float,
        finish_reason: str,
    ) -> None:
        self._tokens = tokens
        self._usage = usage
        self._fail_after_tokens = fail_after_tokens
        self._delay_seconds = delay_seconds
        self._finish_reason = finish_reason
        self.closed = False

    async def events(self) -> AsyncIterator[ProviderEvent]:
        emitted = 0
        try:
            for token in self._tokens:
                if self._fail_after_tokens is not None and emitted >= self._fail_after_tokens:
                    raise ProviderError("mock_after_headers")
                if self._delay_seconds > 0:
                    await asyncio.sleep(self._delay_seconds)
                emitted += 1
                yield TokenDelta(token)
            if self._fail_after_tokens is not None and emitted >= self._fail_after_tokens:
                raise ProviderError("mock_after_headers")
            if self._usage is not None:
                yield UsageReported(self._usage)
            yield StreamDone(self._finish_reason)
        finally:
            self.closed = True

    async def aclose(self) -> None:
        self.closed = True


class MockProvider:
    provider_name = "mock"

    def __init__(
        self,
        *,
        model_id: str = "mock-grounded-v1",
        response_text: str | None = None,
        usage: ProviderUsage | None = None,
        fail_before_headers: bool = False,
        fail_after_tokens: int | None = None,
        delay_seconds: float = 0.0,
        finish_reason: str = "stop",
    ) -> None:
        self.model_id = model_id
        self._response_text = response_text or _DEFAULT_RESPONSE
        self._usage = usage
        self._fail_before_headers = fail_before_headers
        self._fail_after_tokens = fail_after_tokens
        self._delay_seconds = delay_seconds
        self._finish_reason = finish_reason
        self.calls = 0

    async def start_stream(self, request: LLMRequest) -> ProviderStream:
        self.calls += 1
        if self._fail_before_headers:
            raise ProviderError("mock_before_headers")
        tokens = re.findall(r"\S+\s*", self._response_text)
        if not tokens:
            tokens = [self._response_text]
        return MockStream(
            tokens=tokens,
            usage=self._usage,
            fail_after_tokens=self._fail_after_tokens,
            delay_seconds=self._delay_seconds,
            finish_reason=self._finish_reason,
        )

    async def aclose(self) -> None:
        return None
