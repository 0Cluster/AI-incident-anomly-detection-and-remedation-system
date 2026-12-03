"""Optional atomic quota reservation/settlement.

The in-memory backend is for one process and tests. The Redis backend is the
distributed adapter; it is enabled only when explicitly configured. A missing
Redis balance is not auto-provisioned.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass
from typing import Protocol

from redis.asyncio import Redis

from ai_analyst.config import Settings
from ai_analyst.errors import QuotaExceeded
from ai_analyst.telemetry import tenant_hash

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class QuotaReservation:
    reservation_id: str
    tenant_id: str
    reserved_tokens: int


class QuotaBackend(Protocol):
    backend_name: str

    async def reserve(
        self, tenant_id: str, amount: int, ttl_seconds: int
    ) -> QuotaReservation | None: ...

    async def settle(self, reservation: QuotaReservation, actual_tokens: int) -> None: ...

    async def refund(self, reservation: QuotaReservation) -> None: ...

    async def close(self) -> None: ...


class InMemoryQuotaBackend:
    """Single-process quota. Not a multi-worker guarantee."""

    backend_name = "memory"

    def __init__(self, initial_balance: int = 100_000) -> None:
        self._initial_balance = initial_balance
        self._balances: dict[str, int] = {}
        self._reservations: dict[str, QuotaReservation] = {}
        self._lock = asyncio.Lock()

    def _balance_for(self, tenant_id: str) -> int:
        if tenant_id not in self._balances:
            self._balances[tenant_id] = self._initial_balance
        return self._balances[tenant_id]

    async def reserve(
        self, tenant_id: str, amount: int, ttl_seconds: int
    ) -> QuotaReservation | None:
        if amount <= 0:
            raise ValueError("quota amount must be positive")
        async with self._lock:
            balance = self._balance_for(tenant_id)
            if balance < amount:
                return None
            self._balances[tenant_id] = balance - amount
            reservation = QuotaReservation(
                reservation_id=uuid.uuid4().hex,
                tenant_id=tenant_id,
                reserved_tokens=amount,
            )
            self._reservations[reservation.reservation_id] = reservation
            return reservation

    async def settle(self, reservation: QuotaReservation, actual_tokens: int) -> None:
        async with self._lock:
            current = self._reservations.pop(reservation.reservation_id, None)
            if current is None:
                return
            actual = max(0, min(actual_tokens, current.reserved_tokens))
            self._balances[current.tenant_id] = self._balance_for(current.tenant_id) + (
                current.reserved_tokens - actual
            )

    async def refund(self, reservation: QuotaReservation) -> None:
        async with self._lock:
            current = self._reservations.pop(reservation.reservation_id, None)
            if current is None:
                return
            self._balances[current.tenant_id] = self._balance_for(current.tenant_id) + (
                current.reserved_tokens
            )

    async def close(self) -> None:
        return None


_RESERVE_SCRIPT = """
local balance = tonumber(redis.call('GET', KEYS[1]))
if balance == nil then return {-1, 0} end
local amount = tonumber(ARGV[1])
if amount <= 0 then return {-2, balance} end
if balance < amount then return {0, balance} end
redis.call('DECRBY', KEYS[1], amount)
redis.call('HSET', KEYS[2], 'amount', amount, 'tenant', ARGV[2])
redis.call('PEXPIRE', KEYS[2], ARGV[3])
return {1, balance - amount}
"""

_SETTLE_SCRIPT = """
local reserved = tonumber(redis.call('HGET', KEYS[2], 'amount'))
if reserved == nil then return {0, 0} end
local actual = tonumber(ARGV[1])
if actual == nil or actual < 0 then actual = 0 end
if actual > reserved then actual = reserved end
local refund = reserved - actual
redis.call('INCRBY', KEYS[1], refund)
redis.call('DEL', KEYS[2])
return {refund, actual}
"""

_REFUND_SCRIPT = """
local reserved = tonumber(redis.call('HGET', KEYS[2], 'amount'))
if reserved == nil then return 0 end
redis.call('INCRBY', KEYS[1], reserved)
redis.call('DEL', KEYS[2])
return reserved
"""


class RedisQuotaBackend:
    """Distributed quota using atomic Lua scripts.

    Reservation keys expire after a bounded TTL so a stale reservation cannot
    be settled or refunded twice. A process crash after reserve and before
    settle can forfeit the reserved amount permanently; it cannot overspend the
    balance. Settlement refunds the unused reserved amount atomically.
    """

    backend_name = "redis"

    def __init__(self, redis_url: str, *, client: Redis | None = None) -> None:
        self._owned_client = client is None
        self._client = client or Redis.from_url(redis_url, decode_responses=True)

    @staticmethod
    def _balance_key(tenant_id: str) -> str:
        return f"ai:quota:{tenant_id}:balance"

    @staticmethod
    def _reservation_key(tenant_id: str, reservation_id: str) -> str:
        return f"ai:quota:{tenant_id}:reservation:{reservation_id}"

    async def ping(self) -> None:
        await self._client.ping()

    async def set_balance(self, tenant_id: str, amount: int) -> None:
        if amount < 0:
            raise ValueError("balance must be >= 0")
        await self._client.set(self._balance_key(tenant_id), amount)

    async def reserve(
        self, tenant_id: str, amount: int, ttl_seconds: int
    ) -> QuotaReservation | None:
        if amount <= 0:
            raise ValueError("quota amount must be positive")
        reservation_id = uuid.uuid4().hex
        result = await self._client.eval(
            _RESERVE_SCRIPT,
            2,
            self._balance_key(tenant_id),
            self._reservation_key(tenant_id, reservation_id),
            amount,
            tenant_id,
            ttl_seconds * 1000,
        )
        if not isinstance(result, (list, tuple)) or len(result) < 1:
            raise RuntimeError("unexpected quota reservation result")
        if int(result[0]) != 1:
            return None
        return QuotaReservation(
            reservation_id=reservation_id,
            tenant_id=tenant_id,
            reserved_tokens=amount,
        )

    async def settle(self, reservation: QuotaReservation, actual_tokens: int) -> None:
        await self._client.eval(
            _SETTLE_SCRIPT,
            2,
            self._balance_key(reservation.tenant_id),
            self._reservation_key(reservation.tenant_id, reservation.reservation_id),
            actual_tokens,
        )

    async def refund(self, reservation: QuotaReservation) -> None:
        await self._client.eval(
            _REFUND_SCRIPT,
            2,
            self._balance_key(reservation.tenant_id),
            self._reservation_key(reservation.tenant_id, reservation.reservation_id),
        )

    async def close(self) -> None:
        if self._owned_client:
            await self._client.aclose()


class QuotaManager:
    def __init__(self, backend: QuotaBackend | None, *, ttl_seconds: int = 300) -> None:
        self._backend = backend
        self._ttl_seconds = ttl_seconds

    @property
    def enabled(self) -> bool:
        return self._backend is not None

    @property
    def backend_name(self) -> str:
        return self._backend.backend_name if self._backend else "disabled"

    async def start(self) -> None:
        if isinstance(self._backend, RedisQuotaBackend):
            await self._backend.ping()

    async def reserve(self, tenant_id: str, amount: int) -> QuotaReservation | None:
        if self._backend is None or amount <= 0:
            return None
        reservation = await self._backend.reserve(tenant_id, amount, self._ttl_seconds)
        if reservation is None:
            logger.info(
                "quota reservation rejected",
                extra={
                    "event": "quota_rejected",
                    "tenant_hash": tenant_hash(tenant_id),
                    "requested_tokens": amount,
                    "quota_backend": self._backend.backend_name,
                },
            )
            raise QuotaExceeded("The tenant token quota is insufficient.")
        logger.info(
            "quota reserved",
            extra={
                "event": "quota_reserved",
                "tenant_hash": tenant_hash(tenant_id),
                "reserved_tokens": amount,
                "quota_backend": self._backend.backend_name,
            },
        )
        return reservation

    async def settle(self, reservation: QuotaReservation | None, actual_tokens: int) -> None:
        if reservation is None or self._backend is None:
            return
        try:
            await self._backend.settle(reservation, actual_tokens)
            logger.info(
                "quota settled",
                extra={
                    "event": "quota_settled",
                    "tenant_hash": tenant_hash(reservation.tenant_id),
                    "reserved_tokens": reservation.reserved_tokens,
                    "actual_tokens": actual_tokens,
                    "quota_backend": self._backend.backend_name,
                },
            )
        except Exception:  # noqa: BLE001 - accounting failure must not break the stream
            logger.exception(
                "quota settlement failed",
                extra={
                    "event": "quota_settlement_failed",
                    "tenant_hash": tenant_hash(reservation.tenant_id),
                    "quota_backend": self._backend.backend_name,
                },
            )

    async def refund(self, reservation: QuotaReservation | None) -> None:
        if reservation is None or self._backend is None:
            return
        try:
            await self._backend.refund(reservation)
        except Exception:  # noqa: BLE001
            logger.exception(
                "quota refund failed",
                extra={
                    "event": "quota_refund_failed",
                    "tenant_hash": tenant_hash(reservation.tenant_id),
                    "quota_backend": self._backend.backend_name,
                },
            )

    async def close(self) -> None:
        if self._backend is not None:
            await self._backend.close()


def build_quota_manager(settings: Settings) -> QuotaManager:
    if not settings.quota_enabled:
        return QuotaManager(None)
    if settings.quota_backend == "memory":
        return QuotaManager(
            InMemoryQuotaBackend(settings.quota_initial_balance),
            ttl_seconds=settings.quota_reservation_ttl_seconds,
        )
    return QuotaManager(
        RedisQuotaBackend(settings.quota_redis_url),
        ttl_seconds=settings.quota_reservation_ttl_seconds,
    )
