from datetime import date

import pytest
from pydantic import ValidationError

from ai_analyst.auth import authenticator_from_settings
from ai_analyst.config import Settings


def test_settings_redacts_secrets(settings: Settings) -> None:
    summary = settings.redacted_summary()
    assert summary["auth_configured"] is True
    assert summary["llm_provider"] == "mock"
    assert "test-token" not in repr(summary)


def test_api_requires_auth_token(settings: Settings) -> None:
    settings = settings.model_copy(update={"auth_token": None})
    with pytest.raises(ValueError, match="AUTH_TOKEN"):
        authenticator_from_settings(settings)


def test_short_auth_token_rejected(settings: Settings) -> None:
    with pytest.raises(ValidationError):
        Settings(
            auth_token="short",
            auth_tenant="tenant-alpha",
            llm_provider="mock",
        )


def test_price_configuration_requires_version_and_date(settings: Settings) -> None:
    data = settings.model_dump()
    data["price_input_per_million_tokens"] = 1.0
    data["price_output_per_million_tokens"] = 2.0
    with pytest.raises(ValidationError, match="PRICE_VERSION"):
        Settings(**data)


def test_prices_must_be_configured_together(settings: Settings) -> None:
    data = settings.model_dump()
    data["price_input_per_million_tokens"] = 1.0
    with pytest.raises(ValidationError, match="both input and output"):
        Settings(**data)


def test_valid_price_configuration(settings: Settings) -> None:
    configured = settings.model_copy(
        update={
            "price_input_per_million_tokens": 1.0,
            "price_output_per_million_tokens": 2.0,
            "price_version": "test-price-v1",
            "price_effective_date": date(2026, 1, 1),
        }
    )
    assert configured.redacted_summary()["price_version"] == "test-price-v1"


def test_hosted_provider_requires_credentials(settings: Settings) -> None:
    with pytest.raises(ValidationError, match="openai_compatible LLM"):
        Settings(
            auth_token="test-token-0123456789abcdef",
            auth_tenant="tenant-alpha",
            llm_provider="openai_compatible",
            llm_model="real-model",
        )


def test_context_and_output_must_fit_total(settings: Settings) -> None:
    data = settings.model_dump()
    data["max_total_tokens"] = 512
    data["max_context_tokens"] = 800
    data["max_output_tokens"] = 64
    with pytest.raises(ValidationError, match="MAX_CONTEXT"):
        Settings(**data)


def test_chunk_overlap_must_be_smaller_than_chunk(settings: Settings) -> None:
    data = settings.model_dump()
    data["chunk_overlap_chars"] = 400
    data["chunk_max_chars"] = 400
    with pytest.raises(ValidationError, match="chunk_overlap"):
        Settings(**data)


def test_ingestion_can_run_without_api_auth_token(settings: Settings) -> None:
    settings = settings.model_copy(update={"auth_token": None})
    assert settings.redacted_summary()["auth_configured"] is False
