"""Provider factory."""

from __future__ import annotations

from ai_analyst.config import Settings
from ai_analyst.errors import ProviderError
from ai_analyst.providers.base import LLMProvider
from ai_analyst.providers.mock import MockProvider


def build_provider(settings: Settings) -> LLMProvider:
    if settings.llm_provider == "mock":
        return MockProvider(model_id=settings.llm_model)
    if settings.llm_provider == "openai_compatible":
        # Every hosted call goes through the gateway: routing, fallback,
        # circuit breaking, budgets, and per-tenant accounting live there.
        from ai_analyst.gateway.factory import build_gateway

        return build_gateway(settings).provider("default")
    raise ProviderError("provider_config", "Unsupported provider configuration.")
