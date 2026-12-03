"""Provider factory."""

from __future__ import annotations

from ai_analyst.config import Settings
from ai_analyst.errors import ProviderError
from ai_analyst.providers.base import LLMProvider
from ai_analyst.providers.mock import MockProvider
from ai_analyst.providers.openai_compatible import OpenAICompatibleProvider


def build_provider(settings: Settings) -> LLMProvider:
    if settings.llm_provider == "mock":
        return MockProvider(model_id=settings.llm_model)
    if settings.llm_provider == "openai_compatible":
        if not settings.llm_base_url or not settings.llm_api_key:
            raise ProviderError("provider_config", "Hosted provider configuration is incomplete.")
        return OpenAICompatibleProvider(
            base_url=settings.llm_base_url,
            api_key=settings.llm_api_key,
            model_id=settings.llm_model,
            max_tokens_field=settings.llm_max_tokens_field,
            include_usage=settings.llm_include_usage,
            connect_timeout_seconds=settings.llm_connect_timeout_seconds,
            read_timeout_seconds=settings.llm_read_timeout_seconds,
            write_timeout_seconds=settings.llm_write_timeout_seconds,
            pool_timeout_seconds=settings.llm_pool_timeout_seconds,
        )
    raise ProviderError("provider_config", "Unsupported provider configuration.")
