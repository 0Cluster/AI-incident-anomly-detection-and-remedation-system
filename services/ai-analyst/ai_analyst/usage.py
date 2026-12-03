"""Token accounting and configured, clearly-labeled cost estimates."""

from __future__ import annotations

from ai_analyst.config import Settings
from ai_analyst.context import TokenEstimator
from ai_analyst.models import ProviderUsage, UsageRecord, UsageStatus


def finalize_usage(
    *,
    provider_usage: ProviderUsage | None,
    context_estimated_input_tokens: int,
    output_text: str,
    settings: Settings,
    estimator: TokenEstimator | None = None,
    interrupted: bool = False,
) -> UsageRecord:
    token_estimator = estimator or TokenEstimator()

    provider_input = provider_usage.input_tokens if provider_usage else None
    provider_output = provider_usage.output_tokens if provider_usage else None
    provider_complete = provider_input is not None and provider_output is not None

    if provider_complete:
        assert provider_input is not None
        assert provider_output is not None
        input_tokens = provider_input
        output_tokens = provider_output
        total_tokens = (
            provider_usage.total_tokens
            if provider_usage and provider_usage.total_tokens is not None
            else input_tokens + output_tokens
        )
        status = UsageStatus.ACTUAL
        source = "provider"
    else:
        input_tokens = (
            provider_input if provider_input is not None else context_estimated_input_tokens
        )
        output_tokens = (
            provider_output
            if provider_output is not None
            else (token_estimator.estimate_text(output_text) if output_text else 0)
        )
        total_tokens = input_tokens + output_tokens
        if input_tokens == 0 and output_tokens == 0:
            status = UsageStatus.UNKNOWN
            source = "unavailable"
            total_tokens = None
        else:
            status = UsageStatus.ESTIMATED
            if interrupted:
                source = "interrupted_estimate"
            elif provider_usage is not None:
                source = "provider_partial"
            else:
                source = "preflight_estimate"

    cost_usd, cost_status = _estimate_cost(input_tokens, output_tokens, settings)
    return UsageRecord(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
        status=status,
        source=source,
        cost_usd=cost_usd,
        cost_status=cost_status,
        price_version=settings.price_version,
        price_effective_date=(
            settings.price_effective_date.isoformat() if settings.price_effective_date else None
        ),
    )


def _estimate_cost(
    input_tokens: int | None,
    output_tokens: int | None,
    settings: Settings,
) -> tuple[float | None, str]:
    if settings.price_input_per_million_tokens is None:
        return None, "not_configured"
    assert settings.price_output_per_million_tokens is not None
    if input_tokens is None or output_tokens is None:
        return None, "unknown"
    input_cost = (input_tokens / 1_000_000) * settings.price_input_per_million_tokens
    output_cost = (output_tokens / 1_000_000) * settings.price_output_per_million_tokens
    return round(input_cost + output_cost, 8), "estimated"
