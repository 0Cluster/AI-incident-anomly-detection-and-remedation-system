from datetime import date

from ai_analyst.config import Settings
from ai_analyst.models import ProviderUsage, UsageStatus
from ai_analyst.usage import finalize_usage


def test_provider_usage_is_actual_and_cost_is_configured_estimate(settings: Settings) -> None:
    priced = settings.model_copy(
        update={
            "price_input_per_million_tokens": 1.0,
            "price_output_per_million_tokens": 2.0,
            "price_version": "test-v1",
            "price_effective_date": date(2026, 1, 1),
        }
    )
    usage = finalize_usage(
        provider_usage=ProviderUsage(input_tokens=1000, output_tokens=500, total_tokens=1500),
        context_estimated_input_tokens=9999,
        output_text="ignored when provider reports",
        settings=priced,
    )
    assert usage.status == UsageStatus.ACTUAL
    assert usage.source == "provider"
    assert usage.input_tokens == 1000
    assert usage.output_tokens == 500
    assert usage.total_tokens == 1500
    assert usage.cost_usd == 0.002
    assert usage.cost_status == "estimated"
    assert usage.price_version == "test-v1"
    assert usage.price_effective_date == "2026-01-01"


def test_missing_provider_usage_is_estimated_not_actual(settings: Settings) -> None:
    usage = finalize_usage(
        provider_usage=None,
        context_estimated_input_tokens=120,
        output_text="A grounded answer.",
        settings=settings,
    )
    assert usage.status == UsageStatus.ESTIMATED
    assert usage.source == "preflight_estimate"
    assert usage.input_tokens == 120
    assert usage.output_tokens is not None and usage.output_tokens > 0
    assert usage.cost_usd is None
    assert usage.cost_status == "not_configured"


def test_interrupted_usage_is_estimated(settings: Settings) -> None:
    usage = finalize_usage(
        provider_usage=ProviderUsage(input_tokens=50, output_tokens=None),
        context_estimated_input_tokens=100,
        output_text="partial",
        settings=settings,
        interrupted=True,
    )
    assert usage.status == UsageStatus.ESTIMATED
    assert usage.source == "interrupted_estimate"
    assert usage.input_tokens == 50
    assert usage.output_tokens is not None and usage.output_tokens > 0


def test_usage_is_unknown_when_nothing_is_known(settings: Settings) -> None:
    usage = finalize_usage(
        provider_usage=None,
        context_estimated_input_tokens=0,
        output_text="",
        settings=settings,
    )
    assert usage.status == UsageStatus.UNKNOWN
    assert usage.total_tokens is None
    assert usage.cost_usd is None


def test_provider_partial_usage_is_estimated(settings: Settings) -> None:
    usage = finalize_usage(
        provider_usage=ProviderUsage(input_tokens=50, output_tokens=None),
        context_estimated_input_tokens=100,
        output_text="partial",
        settings=settings,
    )
    assert usage.status == UsageStatus.ESTIMATED
    assert usage.source == "provider_partial"
