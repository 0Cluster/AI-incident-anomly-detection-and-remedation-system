"""Provider presets and configuration parsing for the LLM gateway.

Presets are *configuration*, not verification: they record each provider's
documented OpenAI-compatible base URL and conservative capability defaults.
Actual model capabilities vary by model and account, so a deployment must
override ``capabilities`` per model. No preset implies a live test.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from ai_analyst.gateway.models import (
    MAX_URL_CHARS,
    ModelRoute,
    ProviderCapabilities,
    ProviderConfig,
)

MAX_PROVIDERS = 32
MAX_ROUTES = 16
MAX_CONFIG_CHARS = 64 * 1024

# Documented OpenAI-compatible endpoints. Capability defaults are conservative
# and deliberately do not assume tools, JSON schema, or embeddings everywhere.
PRESETS: dict[str, dict[str, Any]] = {
    "openai": {
        "base_url": "https://api.openai.com/v1",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": True,
            "embeddings": True,
            "usage": True,
        },
    },
    "openrouter": {
        "base_url": "https://openrouter.ai/api/v1",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": False,
            "embeddings": False,
            "usage": True,
        },
    },
    "groq": {
        "base_url": "https://api.groq.com/openai/v1",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": False,
            "embeddings": False,
            "usage": True,
        },
    },
    "together": {
        "base_url": "https://api.together.xyz/v1",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": False,
            "embeddings": True,
            "usage": True,
        },
    },
    "fireworks": {
        "base_url": "https://api.fireworks.ai/inference/v1",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": False,
            "embeddings": True,
            "usage": True,
        },
    },
    "deepinfra": {
        "base_url": "https://api.deepinfra.com/v1/openai",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": False,
            "embeddings": True,
            "usage": True,
        },
    },
    "deepseek": {
        "base_url": "https://api.deepseek.com/v1",
        "capabilities": {
            "streaming": True,
            "tools": True,
            "json_mode": True,
            "json_schema": False,
            "embeddings": False,
            "usage": True,
        },
    },
}


class ProviderRegistry:
    """Bounded name-to-configuration map."""

    def __init__(self, providers: Mapping[str, ProviderConfig]) -> None:
        if not providers or len(providers) > MAX_PROVIDERS:
            raise ValueError("a registry needs 1-32 providers")
        self._providers = dict(providers)

    def get(self, name: str) -> ProviderConfig:
        try:
            return self._providers[name]
        except KeyError as error:
            raise ValueError(f"unknown provider: {name}") from error

    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._providers))

    def redacted(self) -> list[dict[str, object]]:
        return [self._providers[name].redacted() for name in self.names()]


def _load_json(value: str, field: str) -> Any:
    if len(value) > MAX_CONFIG_CHARS:
        raise ValueError(f"{field} is too large")
    try:
        return json.loads(value)
    except json.JSONDecodeError as error:
        raise ValueError(f"{field} is not valid JSON") from error


def _provider_config(entry: Mapping[str, Any]) -> ProviderConfig:
    preset_name = entry.get("preset")
    preset = PRESETS.get(str(preset_name), {}) if preset_name else {}
    base_url = entry.get("base_url", preset.get("base_url"))
    if not isinstance(base_url, str):
        raise ValueError("provider base_url is required (or set a preset)")
    capabilities = dict(preset.get("capabilities", {}))
    override = entry.get("capabilities")
    if override is not None:
        if not isinstance(override, Mapping):
            raise ValueError("capabilities must be an object")
        capabilities.update(override)
    headers = entry.get("extra_headers", {})
    if not isinstance(headers, Mapping):
        raise ValueError("extra_headers must be an object")
    return ProviderConfig(
        name=str(entry.get("name", "")),
        base_url=base_url,
        model=str(entry.get("model", "")),
        api_key_env=str(entry.get("api_key_env", "")),
        capabilities=ProviderCapabilities.from_mapping(capabilities),
        max_tokens_field=str(entry.get("max_tokens_field", "max_tokens")),
        include_stream_usage=bool(entry.get("include_stream_usage", True)),
        timeout_seconds=float(entry.get("timeout_seconds", 60.0)),
        max_retries=int(entry.get("max_retries", 2)),
        input_price_per_million=_optional_float(entry.get("input_price_per_million")),
        output_price_per_million=_optional_float(entry.get("output_price_per_million")),
        extra_headers=tuple((str(key), str(value)) for key, value in headers.items()),
        preset=str(preset_name) if preset_name else None,
    )


def _optional_float(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("price must be a number")
    return float(value)


def _route(name: str, entry: object) -> ModelRoute:
    if isinstance(entry, list):
        return ModelRoute(name=name, providers=tuple(str(item) for item in entry))
    if isinstance(entry, Mapping):
        providers = entry.get("providers")
        if not isinstance(providers, list):
            raise ValueError("route providers must be a list")
        model = entry.get("model")
        required = entry.get("required", [])
        if not isinstance(required, list):
            raise ValueError("route required must be a list")
        return ModelRoute(
            name=name,
            providers=tuple(str(item) for item in providers),
            model=str(model) if model is not None else None,
            required=frozenset(str(item) for item in required),
        )
    raise ValueError("route must be a list or an object")


def parse_providers(value: str | None) -> dict[str, ProviderConfig]:
    if value is None or not value.strip():
        return {}
    document = _load_json(value.strip(), "providers")
    if not isinstance(document, list) or not 1 <= len(document) <= MAX_PROVIDERS:
        raise ValueError("providers must be a list of 1-32 entries")
    providers: dict[str, ProviderConfig] = {}
    for entry in document:
        if not isinstance(entry, Mapping):
            raise ValueError("each provider must be an object")
        config = _provider_config(entry)
        if config.name in providers:
            raise ValueError(f"duplicate provider: {config.name}")
        providers[config.name] = config
    return providers


def parse_routes(value: str | None, registry: ProviderRegistry) -> dict[str, ModelRoute]:
    if value is None or not value.strip():
        return {"default": ModelRoute(name="default", providers=registry.names())}
    document = _load_json(value.strip(), "routes")
    if not isinstance(document, Mapping) or not 1 <= len(document) <= MAX_ROUTES:
        raise ValueError("routes must be an object of 1-16 entries")
    routes: dict[str, ModelRoute] = {}
    for name, entry in document.items():
        route = _route(str(name), entry)
        for provider in route.providers:
            registry.get(provider)
        routes[route.name] = route
    if "default" not in routes:
        raise ValueError("a default route is required")
    return routes


def legacy_provider(
    base_url: str,
    model: str,
    max_tokens_field: str,
    include_stream_usage: bool,
) -> ProviderConfig:
    """One OpenAI-compatible provider from the pre-gateway settings."""
    if len(base_url) > MAX_URL_CHARS:
        raise ValueError("base_url is too long")
    return ProviderConfig(
        name="default",
        base_url=base_url,
        model=model,
        api_key_env="AI_ANALYST_LLM_API_KEY",
        capabilities=ProviderCapabilities(
            streaming=True,
            tools=True,
            json_mode=True,
            json_schema=False,
            embeddings=True,
            usage=True,
        ),
        max_tokens_field=max_tokens_field,
        include_stream_usage=include_stream_usage,
    )
