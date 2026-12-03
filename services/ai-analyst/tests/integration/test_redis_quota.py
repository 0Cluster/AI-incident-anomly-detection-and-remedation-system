from __future__ import annotations

import asyncio
import uuid

import pytest
from redis.asyncio import Redis

from ai_analyst.errors import QuotaExceeded
from ai_analyst.quota import QuotaManager, RedisQuotaBackend

pytestmark = pytest.mark.integration


async def _redis_or_skip() -> Redis:
    client = Redis.from_url("redis://127.0.0.1:6379/15", decode_responses=True)
    try:
        await client.ping()
    except Exception as exc:  # noqa: BLE001
        await client.aclose()
        pytest.skip(f"Redis is not available at 127.0.0.1:6379: {exc}")
    return client


@pytest.mark.asyncio
async def test_redis_quota_reservation_is_atomic_and_settlement_refunds() -> None:
    client = await _redis_or_skip()
    tenant = f"test-{uuid.uuid4().hex}"
    backend = RedisQuotaBackend("redis://127.0.0.1:6379/15", client=client)
    try:
        await backend.set_balance(tenant, 100)
        results = await asyncio.gather(
            *(backend.reserve(tenant, 30, ttl_seconds=60) for _ in range(10))
        )
        reservations = [result for result in results if result is not None]
        assert len(reservations) == 3
        balance_key = f"ai:quota:{tenant}:balance"
        assert int(await client.get(balance_key)) == 10
        await backend.settle(reservations[0], actual_tokens=10)
        assert int(await client.get(balance_key)) == 30
        await backend.refund(reservations[1])
        assert int(await client.get(balance_key)) == 60

        manager = QuotaManager(backend)
        with pytest.raises(QuotaExceeded):
            await manager.reserve(tenant, 61)
    finally:
        async for key in client.scan_iter(f"ai:quota:{tenant}:*"):
            await client.delete(key)
        await client.aclose()
