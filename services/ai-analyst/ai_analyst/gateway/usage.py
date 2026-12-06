"""Bounded per-tenant usage and cost accounting for LLM calls."""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import dataclass, field

from ai_analyst.models import ProviderUsage

MAX_TENANTS = 10_000


@dataclass
class TenantUsage:
    requests: int = 0
    fallback_requests: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    cost_usd: float = 0.0
    priced_requests: int = 0
    by_provider: dict[str, int] = field(default_factory=dict)
    by_model: dict[str, int] = field(default_factory=dict)

    def summary(self) -> dict[str, object]:
        return {
            "requests": self.requests,
            "fallback_requests": self.fallback_requests,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "total_tokens": self.total_tokens,
            "cost_usd": round(self.cost_usd, 6),
            "priced_requests": self.priced_requests,
            "by_provider": dict(self.by_provider),
            "by_model": dict(self.by_model),
        }


class UsageLedger:
    """LRU-bounded per-tenant totals.

    Thread-safe and allocation-bounded: at most ``max_tenants`` entries and a
    fixed set of provider/model labels per tenant. When ``tenant_token_budget``
    is set, the gateway checks it before a call and records actual usage after.
    """

    def __init__(
        self,
        max_tenants: int = MAX_TENANTS,
        tenant_token_budget: int | None = None,
    ) -> None:
        if not 1 <= max_tenants <= MAX_TENANTS:
            raise ValueError("max_tenants out of bounds")
        if tenant_token_budget is not None and not 1 <= tenant_token_budget <= 10**12:
            raise ValueError("tenant_token_budget out of bounds")
        self._max_tenants = max_tenants
        self._tenant_token_budget = tenant_token_budget
        self._lock = threading.Lock()
        self._usage: OrderedDict[str, TenantUsage] = OrderedDict()

    def _entry(self, tenant: str) -> TenantUsage:
        if tenant in self._usage:
            self._usage.move_to_end(tenant)
            return self._usage[tenant]
        while len(self._usage) >= self._max_tenants:
            self._usage.popitem(last=False)
        usage = TenantUsage()
        self._usage[tenant] = usage
        return usage

    def record(
        self,
        tenant: str,
        provider: str,
        model: str,
        usage: ProviderUsage,
        cost_usd: float | None,
        *,
        fallback: bool = False,
    ) -> None:
        with self._lock:
            entry = self._entry(tenant)
            entry.requests += 1
            if fallback:
                entry.fallback_requests += 1
            input_tokens = usage.input_tokens or 0
            output_tokens = usage.output_tokens or 0
            total = usage.total_tokens or (input_tokens + output_tokens)
            entry.input_tokens += input_tokens
            entry.output_tokens += output_tokens
            entry.total_tokens += total
            if cost_usd is not None:
                entry.cost_usd += cost_usd
                entry.priced_requests += 1
            entry.by_provider[provider] = entry.by_provider.get(provider, 0) + 1
            entry.by_model[model] = entry.by_model.get(model, 0) + 1

    def spent_tokens(self, tenant: str) -> int:
        with self._lock:
            entry = self._usage.get(tenant)
            return 0 if entry is None else entry.total_tokens

    def remaining_tokens(self, tenant: str) -> int | None:
        if self._tenant_token_budget is None:
            return None
        return max(0, self._tenant_token_budget - self.spent_tokens(tenant))

    def tenant_budget(self) -> int | None:
        return self._tenant_token_budget

    def summary(self, tenant: str) -> dict[str, object]:
        with self._lock:
            entry = self._usage.get(tenant)
            if entry is None:
                return TenantUsage().summary()
            return entry.summary()

    def tracked_tenants(self) -> int:
        with self._lock:
            return len(self._usage)
