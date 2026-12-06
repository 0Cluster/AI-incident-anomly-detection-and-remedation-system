"""Optional live-provider smoke test.

Skipped unless ``AI_ANALYST_LIVE_PROVIDER_TEST=1`` and gateway provider
configuration plus credentials are present in the environment. It is never
required for ordinary local tests, and it never asserts model quality or
latency - only that the real endpoint answers through the gateway.
"""

from __future__ import annotations

import os

import pytest

from ai_analyst.config import Settings
from ai_analyst.gateway.factory import build_gateway
from ai_analyst.gateway.models import GatewayContext, GatewayRequest

pytestmark = pytest.mark.integration

LIVE = os.environ.get("AI_ANALYST_LIVE_PROVIDER_TEST") == "1"
CONFIGURED = bool(os.environ.get("AI_ANALYST_LLM_PROVIDERS"))


@pytest.mark.asyncio
@pytest.mark.skipif(
    not (LIVE and CONFIGURED),
    reason="set AI_ANALYST_LIVE_PROVIDER_TEST=1 and AI_ANALYST_LLM_PROVIDERS with credentials",
)
async def test_live_provider_answers_through_the_gateway() -> None:
    settings = Settings()
    gateway = build_gateway(settings)
    try:
        result = await gateway.complete(
            GatewayRequest(
                messages=({"role": "user", "content": "Reply with the single word: pong"},),
                max_output_tokens=8,
                temperature=0.0,
            ),
            GatewayContext(tenant_id="live-smoke", request_id="live-1"),
        )
    finally:
        await gateway.aclose()
    assert result.provider
    assert result.model
    assert result.text.strip()
    # No quality claim: any non-empty answer from the real endpoint passes.
