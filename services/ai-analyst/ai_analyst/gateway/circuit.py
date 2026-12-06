"""Circuit breakers and provider health counters for the LLM gateway."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from enum import Enum

MAX_HEALTH_PROVIDERS = 128


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class CircuitBreaker:
    """Consecutive-failure breaker with a bounded cooldown.

    ``CLOSED`` passes calls. After ``failure_threshold`` consecutive failures it
    opens for ``cooldown_seconds``, then allows one probe (``HALF_OPEN``). A
    successful probe closes it; a failed probe reopens it for the same bounded
    cooldown.
    """

    failure_threshold: int = 5
    cooldown_seconds: float = 30.0
    _failures: int = field(default=0, init=False)
    _opened_at: float | None = field(default=None, init=False)
    _probe_in_flight: bool = field(default=False, init=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)

    def __post_init__(self) -> None:
        if not 1 <= self.failure_threshold <= 100:
            raise ValueError("failure_threshold out of bounds")
        if not 1.0 <= self.cooldown_seconds <= 3_600.0:
            raise ValueError("cooldown_seconds out of bounds")

    def state(self, now: float) -> CircuitState:
        with self._lock:
            if self._opened_at is None:
                return CircuitState.CLOSED
            if now - self._opened_at >= self.cooldown_seconds:
                return CircuitState.HALF_OPEN
            return CircuitState.OPEN

    def allow(self, now: float) -> bool:
        with self._lock:
            if self._opened_at is None:
                return True
            if now - self._opened_at < self.cooldown_seconds:
                return False
            if self._probe_in_flight:
                return False
            self._probe_in_flight = True
            return True

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at = None
            self._probe_in_flight = False

    def record_failure(self, now: float) -> None:
        with self._lock:
            self._probe_in_flight = False
            self._failures += 1
            if self._failures >= self.failure_threshold:
                self._opened_at = now

    def failures(self) -> int:
        with self._lock:
            return self._failures


@dataclass
class ProviderHealth:
    attempts: int = 0
    successes: int = 0
    failures: int = 0
    rate_limits: int = 0
    timeouts: int = 0
    circuit_opens: int = 0
    last_error: str | None = None
    last_success_at: float | None = None
    last_failure_at: float | None = None

    def snapshot(self, breaker: CircuitBreaker, now: float) -> dict[str, object]:
        return {
            "attempts": self.attempts,
            "successes": self.successes,
            "failures": self.failures,
            "rate_limits": self.rate_limits,
            "timeouts": self.timeouts,
            "circuit_opens": self.circuit_opens,
            "circuit": breaker.state(now).value,
            "consecutive_failures": breaker.failures(),
            "last_error": self.last_error,
            "last_success_at": self.last_success_at,
            "last_failure_at": self.last_failure_at,
        }


class ProviderHealthRegistry:
    """Bounded, thread-safe health and breaker state per provider name."""

    def __init__(
        self,
        failure_threshold: int = 5,
        cooldown_seconds: float = 30.0,
        max_providers: int = MAX_HEALTH_PROVIDERS,
    ) -> None:
        if not 1 <= max_providers <= MAX_HEALTH_PROVIDERS:
            raise ValueError("max_providers out of bounds")
        self._failure_threshold = failure_threshold
        self._cooldown_seconds = cooldown_seconds
        self._max_providers = max_providers
        self._lock = threading.Lock()
        self._health: dict[str, ProviderHealth] = {}
        self._breakers: dict[str, CircuitBreaker] = {}

    def _entry(self, provider: str) -> tuple[ProviderHealth, CircuitBreaker]:
        with self._lock:
            if provider not in self._health:
                if len(self._health) >= self._max_providers:
                    oldest = next(iter(self._health))
                    self._health.pop(oldest, None)
                    self._breakers.pop(oldest, None)
                self._health[provider] = ProviderHealth()
                self._breakers[provider] = CircuitBreaker(
                    failure_threshold=self._failure_threshold,
                    cooldown_seconds=self._cooldown_seconds,
                )
            health = self._health[provider]
            breaker = self._breakers[provider]
            return health, breaker

    def health(self, provider: str) -> ProviderHealth:
        return self._entry(provider)[0]

    def breaker(self, provider: str) -> CircuitBreaker:
        return self._entry(provider)[1]

    def record_success(self, provider: str, now: float) -> None:
        health, breaker = self._entry(provider)
        with self._lock:
            health.attempts += 1
            health.successes += 1
            health.last_success_at = now
        breaker.record_success()

    def record_failure(
        self, provider: str, category: str, now: float, timeout: bool = False
    ) -> None:
        health, breaker = self._entry(provider)
        with self._lock:
            health.attempts += 1
            health.failures += 1
            health.last_error = category
            health.last_failure_at = now
            if category == "provider_rate_limit":
                health.rate_limits += 1
            if timeout:
                health.timeouts += 1
        before = breaker.state(now)
        breaker.record_failure(now)
        if before is not CircuitState.OPEN and breaker.state(now) is CircuitState.OPEN:
            with self._lock:
                health.circuit_opens += 1

    def snapshot(self, now: float) -> dict[str, dict[str, object]]:
        with self._lock:
            names = list(self._health)
            health = dict(self._health)
            breakers = dict(self._breakers)
        return {
            name: health[name].snapshot(breakers[name], now)
            for name in names
        }
