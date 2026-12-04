from __future__ import annotations

import pytest

from ai_analyst.config import Settings
from ai_analyst.models import AuthContext, IncidentAnalysisRequest
from ai_analyst.platform_mcp.server import build_platform_server
from ai_analyst.platform_mcp.settings import PlatformMCPSettings
from ai_analyst.react.models import InvestigationStatus, ObservationStatus
from ai_analyst.react.planner import MockReActPlanner
from ai_analyst.react.runtime import ReActRuntime
from ai_analyst.react.service import IncidentInvestigator
from ai_analyst.react.settings import ReActSettings
from ai_analyst.react.toolbox import MCPToolbox
from tests.conftest import FakeRetriever


def incident() -> IncidentAnalysisRequest:
    return IncidentAnalysisRequest(
        incident_id="inc-flow-1",
        title="Checkout and ingestion degradation",
        summary="Checkout errors increased while ingestion lag rose.",
        service="checkout-api",
        event_type="payment.failed",
        signals=["consumer lag 2156", "lock wait 4.2s"],
    )


@pytest.mark.asyncio
async def test_incident_to_rag_to_bounded_react_to_mcp_to_report(
    settings: Settings,
) -> None:
    retriever = FakeRetriever()
    server = build_platform_server(PlatformMCPSettings())
    toolbox = MCPToolbox(server, read_timeout_seconds=4.0)
    react_settings = ReActSettings(
        max_tool_hops=5,
        deadline_seconds=5.0,
        tool_timeout_seconds=2.0,
    )
    runtime = ReActRuntime(react_settings, MockReActPlanner(), toolbox)
    investigator = IncidentInvestigator(
        settings,
        react_settings,
        retriever,  # type: ignore[arg-type]
        runtime,
    )

    async with toolbox:
        run = await investigator.investigate(
            incident(),
            AuthContext(tenant_id="tenant-alpha", subject="test"),
        )

    assert run.status is InvestigationStatus.COMPLETED
    assert run.hops_attempted == 3
    assert run.tool_calls_dispatched == 3
    assert run.context_source_ids == ["S1"]
    assert run.retrieval_mode == "hybrid"
    assert not run.retrieval_degraded
    assert [observation.tool for observation in run.observations] == [
        "get_recent_error_events",
        "get_kafka_consumer_lag",
        "inspect_mysql_locks",
    ]
    assert all(observation.status is ObservationStatus.OK for observation in run.observations)
    assert [observation.evidence_id for observation in run.observations] == ["E1", "E2", "E3"]
    assert run.report.root_cause_status == "not_confirmed"
    assert {item.evidence_id for item in run.report.evidence} >= {"S1", "E1", "E2", "E3"}
    assert run.report.findings
    assert run.report.uncertainty
    assert run.report.suggested_next_checks
