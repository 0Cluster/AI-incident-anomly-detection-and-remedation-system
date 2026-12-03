from __future__ import annotations

import asyncio

import pytest

from ai_analyst.errors import QuotaExceeded
from ai_analyst.quota import InMemoryQuotaBackend, QuotaManager


@pytest.mark.asyncio
async def test_memory_quota_concurrent_reservations_cannot_overspend() -> None:
    backend = InMemoryQuotaBackend(initial_balance=100)
    results = await asyncio.gather(
        *(backend.reserve("tenant-alpha", 30, ttl_seconds=60) for _ in range(10))
    )
    reservations = [result for result in results if result is not None]
    assert len(reservations) == 3
    assert await backend.reserve("tenant-alpha", 11, ttl_seconds=60) is None
    await backend.settle(reservations[0], actual_tokens=10)
    assert await backend.reserve("tenant-alpha", 19, ttl_seconds=60) is not None


@pytest.mark.asyncio
async def test_memory_quota_settle_refunds_unused_and_refund_is_idempotent() -> None:
    backend = InMemoryQuotaBackend(initial_balance=100)
    reservation = await backend.reserve("tenant-alpha", 50, ttl_seconds=60)
    assert reservation is not None
    await backend.settle(reservation, actual_tokens=20)
    assert await backend.reserve("tenant-alpha", 70, ttl_seconds=60) is not None
    await backend.refund(reservation)
    await backend.refund(reservation)
    assert await backend.reserve("tenant-alpha", 30, ttl_seconds=60) is None


@pytest.mark.asyncio
async def test_disabled_quota_is_a_noop() -> None:
    manager = QuotaManager(None)
    assert manager.enabled is False
    assert await manager.reserve("tenant-alpha", 100) is None
    await manager.settle(None, 10)
    await manager.refund(None)


@pytest.mark.asyncio
async def test_quota_manager_raises_when_balance_is_insufficient() -> None:
    manager = QuotaManager(InMemoryQuotaBackend(initial_balance=10))
    with pytest.raises(QuotaExceeded):
        await manager.reserve("tenant-alpha", 11)
