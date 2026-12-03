"""Bounded provider concurrency and queue wait."""

from __future__ import annotations

import asyncio

from ai_analyst.errors import ProviderBusy


class ProviderSlot:
    def __init__(self, semaphore: asyncio.Semaphore) -> None:
        self._semaphore = semaphore
        self._released = False

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._semaphore.release()


class ProviderConcurrencyLimiter:
    def __init__(self, limit: int, queue_wait_seconds: float) -> None:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        if queue_wait_seconds <= 0:
            raise ValueError("queue_wait_seconds must be positive")
        self._semaphore = asyncio.Semaphore(limit)
        self._queue_wait_seconds = queue_wait_seconds

    async def acquire(self) -> ProviderSlot:
        try:
            await asyncio.wait_for(
                self._semaphore.acquire(),
                timeout=self._queue_wait_seconds,
            )
        except TimeoutError as exc:
            raise ProviderBusy("The provider concurrency queue wait expired.") from exc
        return ProviderSlot(self._semaphore)
