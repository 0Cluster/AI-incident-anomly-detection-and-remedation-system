from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from ai_analyst.concurrency import ProviderConcurrencyLimiter
from ai_analyst.config import Settings
from ai_analyst.errors import ProviderBusy, ProviderError
from ai_analyst.models import AuthContext, IncidentAnalysisRequest
from ai_analyst.providers.base import LLMRequest, ProviderEvent, TokenDelta
from ai_analyst.quota import InMemoryQuotaBackend, QuotaManager
from ai_analyst.service import AnalysisService
from ai_analyst.telemetry import Metrics
from tests.conftest import FakeProvider, FakeRetriever, FakeStream, outcome, parse_sse


def request() -> IncidentAnalysisRequest:
    return IncidentAnalysisRequest(
        incident_id="inc-service-1",
        title="Payment failures",
        summary="Payment authorization failures are rising.",
        service="checkout",
        event_type="payment_authorization_failed",
    )


def build_service(
    settings: Settings,
    *,
    retriever: FakeRetriever | None = None,
    provider: FakeProvider | None = None,
) -> tuple[AnalysisService, FakeRetriever, FakeProvider]:
    retriever = retriever or FakeRetriever()
    provider = provider or FakeProvider()
    service = AnalysisService(
        settings,
        retriever,  # type: ignore[arg-type]
        provider,
        QuotaManager(InMemoryQuotaBackend(1_000_000)),
        Metrics(),
    )
    return service, retriever, provider


class SlowStream:
    def __init__(self, delay: float = 0.05) -> None:
        self.delay = delay
        self.closed = False

    async def events(self) -> AsyncIterator[ProviderEvent]:
        await asyncio.sleep(self.delay)
        yield TokenDelta("late")
        self.closed = True

    async def aclose(self) -> None:
        self.closed = True


class SlowStartProvider(FakeProvider):
    def __init__(self) -> None:
        super().__init__()
        self.started = asyncio.Event()
        self.delay = 0.2

    async def start_stream(self, request: LLMRequest) -> FakeStream:
        self.calls.append(request)
        self.started.set()
        await asyncio.sleep(self.delay)
        if self.stream is None:
            self.stream = FakeStream([TokenDelta("grounded [S1].")])
        return self.stream


@pytest.mark.asyncio
async def test_client_disconnect_closes_stream_and_releases_slot(settings: Settings) -> None:
    tight = settings.model_copy(
        update={"provider_max_concurrency": 1, "provider_queue_wait_seconds": 0.05}
    )
    provider = FakeProvider(stream=FakeStream([TokenDelta("one"), TokenDelta("two")]))
    service, _, _ = build_service(tight, provider=provider)
    prepared = await service.prepare(request(), AuthContext("tenant-alpha"), "req-cancel")
    calls = 0

    async def disconnected() -> bool:
        nonlocal calls
        calls += 1
        return calls >= 3

    chunks = [chunk async for chunk in service.stream(prepared, is_disconnected=disconnected)]
    assert len(chunks) == 2
    assert provider.stream is not None and provider.stream.closed
    # The limiter has one slot; a second prepare proves the cancelled slot was released.
    second = await service.prepare(request(), AuthContext("tenant-alpha"), "req-after-cancel")
    assert second.provider_stream is not None
    async for _ in service.stream(second, is_disconnected=_never_disconnected):
        pass


@pytest.mark.asyncio
async def test_cancellation_during_provider_start_releases_slot_and_quota(
    settings: Settings,
) -> None:
    tight = settings.model_copy(
        update={"provider_max_concurrency": 1, "provider_queue_wait_seconds": 0.05}
    )
    provider = SlowStartProvider()
    service, _, _ = build_service(tight, provider=provider)
    task = asyncio.create_task(
        service.prepare(request(), AuthContext("tenant-alpha"), "req-cancel-start")
    )
    await asyncio.wait_for(provider.started.wait(), timeout=1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    provider.delay = 0.0
    prepared = await service.prepare(request(), AuthContext("tenant-alpha"), "req-after-cancel")
    assert prepared.provider_stream is not None
    async for _ in service.stream(prepared, is_disconnected=_never_disconnected):
        pass


@pytest.mark.asyncio
async def test_stream_timeout_emits_usage_and_error(settings: Settings) -> None:
    tight = settings.model_copy(update={"request_timeout_seconds": 0.01})
    provider = FakeProvider(stream=SlowStream(delay=0.05))  # type: ignore[arg-type]
    service, _, _ = build_service(tight, provider=provider)
    prepared = await service.prepare(request(), AuthContext("tenant-alpha"), "req-timeout")
    chunks = [
        chunk async for chunk in service.stream(prepared, is_disconnected=_never_disconnected)
    ]
    events = parse_sse("".join(chunks))
    assert [name for name, _ in events] == ["meta", "usage", "error"]
    assert events[-1][1]["code"] == "request_timeout"


@pytest.mark.asyncio
async def test_provider_start_failure_releases_slot_and_allows_retry(settings: Settings) -> None:
    tight = settings.model_copy(
        update={"provider_max_concurrency": 1, "provider_queue_wait_seconds": 0.05}
    )
    provider = FakeProvider(start_error=ProviderError("provider_auth"))
    service, _, _ = build_service(tight, provider=provider)
    with pytest.raises(ProviderError):
        await service.prepare(request(), AuthContext("tenant-alpha"), "req-fail")
    provider.start_error = None
    prepared = await service.prepare(request(), AuthContext("tenant-alpha"), "req-retry")
    assert prepared.provider_stream is not None


@pytest.mark.asyncio
async def test_concurrency_limiter_releases_slots_and_bounds_queue_wait() -> None:
    limiter = ProviderConcurrencyLimiter(1, 0.02)
    slot = await limiter.acquire()
    with pytest.raises(ProviderBusy):
        await limiter.acquire()
    slot.release()
    second = await limiter.acquire()
    second.release()


@pytest.mark.asyncio
async def test_insufficient_evidence_does_not_start_provider(settings: Settings) -> None:
    retriever = FakeRetriever(result=outcome([]))
    provider = FakeProvider()
    service, _, _ = build_service(settings, retriever=retriever, provider=provider)
    prepared = await service.prepare(request(), AuthContext("tenant-alpha"), "req-empty")
    assert prepared.insufficient is True
    assert prepared.provider_stream is None
    assert provider.calls == []


@pytest.mark.asyncio
async def test_provider_error_after_tokens_is_not_retried_with_another_provider(
    settings: Settings,
) -> None:
    provider = FakeProvider(stream=FakeStream([TokenDelta("partial")], error_after=1))
    service, _, _ = build_service(settings, provider=provider)
    prepared = await service.prepare(request(), AuthContext("tenant-alpha"), "req-provider-error")
    chunks = [
        chunk async for chunk in service.stream(prepared, is_disconnected=_never_disconnected)
    ]
    events = parse_sse("".join(chunks))
    assert [name for name, _ in events] == ["meta", "token", "usage", "error"]
    assert len(provider.calls) == 1


async def _never_disconnected() -> bool:
    return False
