"""Build the gateway from settings.

Provider keys are read from the environment by name at call time; only the
legacy ``llm_api_key`` setting is injected directly (it already came from the
environment or an explicit test value).
"""

from __future__ import annotations

from collections.abc import Mapping

from ai_analyst.config import Settings
from ai_analyst.errors import ProviderError
from ai_analyst.gateway.circuit import ProviderHealthRegistry
from ai_analyst.gateway.gateway import LlmGateway, resolve_api_key
from ai_analyst.gateway.openai import OpenAiCompatibleAdapter
from ai_analyst.gateway.registry import (
    ProviderRegistry,
    legacy_provider,
    parse_providers,
    parse_routes,
)
from ai_analyst.gateway.usage import UsageLedger


def build_gateway(
    settings: Settings,
    injected_keys: Mapping[str, str] | None = None,
) -> LlmGateway:
    keys: dict[str, str] = dict(injected_keys or {})
    if settings.llm_api_key is not None:
        keys.setdefault("AI_ANALYST_LLM_API_KEY", settings.llm_api_key.get_secret_value())

    providers = parse_providers(settings.llm_providers_json)
    if not providers:
        if not settings.llm_base_url or not settings.llm_api_key:
            raise ProviderError(
                "provider_config", "Hosted provider configuration is incomplete."
            )
        legacy = legacy_provider(
            settings.llm_base_url,
            settings.llm_model,
            settings.llm_max_tokens_field,
            settings.llm_include_usage,
        )
        providers = {legacy.name: legacy}

    registry = ProviderRegistry(providers)
    routes = parse_routes(settings.llm_routes_json, registry)

    adapters: dict[str, OpenAiCompatibleAdapter] = {}
    for name in registry.names():
        provider = registry.get(name)

        def key_for(env_name: str = provider.api_key_env) -> str | None:
            return resolve_api_key(env_name, keys)

        adapters[name] = OpenAiCompatibleAdapter(
            name=name,
            base_url=provider.base_url,
            model=provider.model,
            capabilities=provider.capabilities,
            api_key=key_for,
            extra_headers=provider.extra_headers,
            connect_timeout_seconds=settings.llm_connect_timeout_seconds,
            read_timeout_seconds=settings.llm_read_timeout_seconds,
            write_timeout_seconds=settings.llm_write_timeout_seconds,
            pool_timeout_seconds=settings.llm_pool_timeout_seconds,
        )

    health = ProviderHealthRegistry(
        failure_threshold=settings.llm_circuit_failures,
        cooldown_seconds=settings.llm_circuit_cooldown_seconds,
    )
    ledger = UsageLedger(tenant_token_budget=settings.llm_tenant_token_budget)
    return LlmGateway(
        registry,
        routes,
        adapters,
        health=health,
        ledger=ledger,
        max_attempts=settings.llm_max_attempts,
        backoff_base_seconds=settings.llm_backoff_base_seconds,
        backoff_max_seconds=settings.llm_backoff_max_seconds,
    )
