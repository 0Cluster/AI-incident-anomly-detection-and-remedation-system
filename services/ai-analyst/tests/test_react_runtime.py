from __future__ import annotations

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import pytest

from ai_analyst.models import AuthContext, ContextBundle, IncidentAnalysisRequest
from ai_analyst.providers.mock import MockProvider
from ai_analyst.react.models import (
    InvestigationReport,
    InvestigationStatus,
    ObservationStatus,
    PlannerAction,
    ReportFinding,
    ToolSpec,
)
from ai_analyst.react.planner import (
    PlannerProtocolError,
    PlannerState,
    ProviderReActPlanner,
)
from ai_analyst.react.runtime import InvestigationInput, ReActRuntime
from ai_analyst.react.settings import ReActSettings
from ai_analyst.react.toolbox import ToolCallOutcome
from tests.conftest import source

NOW = datetime(2026, 12, 3, 9, 15, tzinfo=UTC)


def tool_specs() -> tuple[ToolSpec, ...]:
    return (
        ToolSpec(
            name="get_recent_error_events",
            description="Recent error events.",
            input_schema={
                "type": "object",
                "properties": {
                    "source": {"type": "string", "enum": ["checkout-api"]},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                },
                "required": ["source"],
            },
        ),
        ToolSpec(
            name="get_kafka_consumer_lag",
            description="Kafka lag.",
            input_schema={
                "type": "object",
                "properties": {"consumer_group": {"type": "string"}},
                "required": ["consumer_group"],
            },
        ),
        ToolSpec(
            name="inspect_mysql_locks",
            description="MySQL lock metadata.",
            input_schema={"type": "object", "properties": {}},
        ),
    )


def context_bundle(*, source_ids: tuple[str, ...] = ("S1",)) -> ContextBundle:
    sources = tuple(source(source_id=item) for item in source_ids)
    return ContextBundle(
        messages=(
            {"role": "system", "content": "bounded runbook context"},
            {"role": "user", "content": "Incident facts and <evidence>runbook</evidence>"},
        ),
        sources=sources,
        estimated_prompt_tokens=100,
        truncated=False,
        insufficient=not sources,
    )


def incident() -> IncidentAnalysisRequest:
    return IncidentAnalysisRequest(
        incident_id="inc-react-1",
        title="Checkout failures",
        summary="Checkout errors and lag are rising.",
        service="checkout-api",
        event_type="payment.failed",
    )


def report(*evidence_ids: str, root_cause: str = "not_confirmed") -> InvestigationReport:
    return InvestigationReport(
        summary="Bounded evidence was collected; the investigation remains conditional.",
        root_cause_status=root_cause,  # type: ignore[arg-type]
        findings=[
            ReportFinding(
                statement="The available evidence supports the stated next checks.",
                evidence_ids=list(evidence_ids),
                confidence="high" if root_cause == "confirmed" else "low",
            )
        ],
        uncertainty=["Point-in-time evidence."],
        suggested_next_checks=["Compare timestamps with the incident window."],
    )


def input_data(context: ContextBundle | None = None) -> InvestigationInput:
    return InvestigationInput(
        request=incident(),
        auth=AuthContext("tenant-alpha"),
        context=context or context_bundle(),
        retrieved_at=NOW,
    )


def payload(events: int = 1) -> dict[str, Any]:
    return {
        "requested_source": "checkout-api",
        "observed_at": NOW.isoformat(),
        "events": [
            {"event_id": f"evt-{index}", "event_type": "payment.failed"} for index in range(events)
        ],
        "source": {"name": "fixture.events"},
    }


class FakeToolbox:
    def __init__(self, tools: Sequence[ToolSpec] | None = None) -> None:
        self.tools = tuple(tools or tool_specs())
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.outcome: ToolCallOutcome | None = None
        self.error: Exception | None = None
        self.delay = 0.0

    async def list_tools(self) -> tuple[ToolSpec, ...]:
        return self.tools

    async def call_tool(
        self, name: str, arguments: dict[str, Any], *, timeout_seconds: float
    ) -> ToolCallOutcome:
        self.calls.append((name, arguments))
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.error is not None:
            raise self.error
        if self.outcome is not None:
            return self.outcome
        return ToolCallOutcome(is_error=False, structured=payload(), text="")


class ScriptedPlanner:
    def __init__(self, actions: Sequence[PlannerAction]) -> None:
        self.actions = list(actions)
        self.calls: list[PlannerState] = []

    async def next_action(self, state: PlannerState, *, deadline: float) -> PlannerAction:
        del deadline
        self.calls.append(state)
        if not self.actions:
            return PlannerAction(thought="No more actions.", report=report("S1"))
        return self.actions.pop(0)


class ErrorPlanner:
    async def next_action(self, state: PlannerState, *, deadline: float) -> PlannerAction:
        del state, deadline
        raise RuntimeError("planner failed")


class SlowPlanner:
    def __init__(self, delay: float) -> None:
        self.delay = delay

    async def next_action(self, state: PlannerState, *, deadline: float) -> PlannerAction:
        del state, deadline
        await asyncio.sleep(self.delay)
        return PlannerAction(thought="late", report=report("S1"))


async def run(
    planner: Any,
    toolbox: FakeToolbox,
    *,
    data: InvestigationInput | None = None,
    deadline_seconds: float = 2.0,
    tool_timeout_seconds: float = 1.0,
    max_observation_chars: int = 4000,
) -> Any:
    settings = ReActSettings(
        max_tool_hops=5,
        deadline_seconds=deadline_seconds,
        tool_timeout_seconds=tool_timeout_seconds,
        max_observation_chars=max_observation_chars,
    )
    runtime = ReActRuntime(settings, planner, toolbox)
    return await runtime.run(data or input_data())


@pytest.mark.asyncio
async def test_final_with_zero_tools() -> None:
    toolbox = FakeToolbox()
    result = await run(
        ScriptedPlanner([PlannerAction(thought="done", report=report("S1"))]), toolbox
    )
    assert result.status is InvestigationStatus.COMPLETED
    assert result.hops_attempted == 0
    assert result.tool_calls_dispatched == 0
    assert toolbox.calls == []
    assert [item.evidence_id for item in result.report.evidence] == ["S1"]


@pytest.mark.asyncio
async def test_successful_tool_call_and_evidence_id() -> None:
    toolbox = FakeToolbox()
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="check errors",
                tool="get_recent_error_events",
                arguments={"source": "checkout-api", "limit": 2},
            ),
            PlannerAction(thought="done", report=report("E1")),
        ]
    )
    result = await run(planner, toolbox)
    assert result.status is InvestigationStatus.COMPLETED
    assert result.hops_attempted == 1
    assert result.tool_calls_dispatched == 1
    assert result.observations[0].status is ObservationStatus.OK
    assert result.observations[0].evidence_id == "E1"
    assert result.observations[0].source_timestamp == NOW
    assert result.report.root_cause_status == "not_confirmed"


@pytest.mark.asyncio
async def test_invalid_arguments_never_reach_tool() -> None:
    toolbox = FakeToolbox()
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="bad limit",
                tool="get_recent_error_events",
                arguments={"source": "checkout-api", "limit": 101},
            ),
            PlannerAction(thought="done", report=report("S1")),
        ]
    )
    result = await run(planner, toolbox)
    assert toolbox.calls == []
    assert result.observations[0].status is ObservationStatus.INVALID_ARGUMENTS


@pytest.mark.asyncio
async def test_discovered_schema_cannot_enable_extra_arguments() -> None:
    loose = tool_specs()[0].model_copy(
        update={
            "input_schema": {
                "type": "object",
                "properties": {
                    "source": {"type": "string", "enum": ["checkout-api"]},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                },
                "required": ["source"],
                "additionalProperties": True,
            }
        }
    )
    toolbox = FakeToolbox([loose])
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="inject",
                tool="get_recent_error_events",
                arguments={"source": "checkout-api", "limit": 2, "sql": "SELECT 1"},
            ),
            PlannerAction(thought="done", report=report("S1")),
        ]
    )
    result = await run(planner, toolbox)
    assert toolbox.calls == []
    assert result.observations[0].status is ObservationStatus.INVALID_ARGUMENTS


@pytest.mark.asyncio
async def test_unknown_tool_never_reaches_toolbox() -> None:
    toolbox = FakeToolbox()
    planner = ScriptedPlanner(
        [
            PlannerAction(thought="sql", tool="query_db", arguments={"sql": "SELECT 1"}),
            PlannerAction(thought="done", report=report("S1")),
        ]
    )
    result = await run(planner, toolbox)
    assert toolbox.calls == []
    assert result.observations[0].status is ObservationStatus.UNKNOWN_TOOL


@pytest.mark.asyncio
async def test_repeated_identical_call_is_blocked() -> None:
    toolbox = FakeToolbox()
    call = PlannerAction(
        thought="same",
        tool="get_recent_error_events",
        arguments={"source": "checkout-api", "limit": 2},
    )
    planner = ScriptedPlanner(
        [call, call.model_copy(), PlannerAction(thought="done", report=report("E1"))]
    )
    result = await run(planner, toolbox)
    assert len(toolbox.calls) == 1
    assert [item.status for item in result.observations] == [
        ObservationStatus.OK,
        ObservationStatus.DUPLICATE_CALL,
    ]


@pytest.mark.asyncio
async def test_exactly_five_attempted_hops_and_sixth_blocked() -> None:
    toolbox = FakeToolbox()
    actions = [
        PlannerAction(
            thought=f"call {index}",
            tool="get_recent_error_events",
            arguments={"source": "checkout-api", "limit": index},
        )
        for index in range(1, 7)
    ]
    result = await run(ScriptedPlanner(actions), toolbox)
    assert len(toolbox.calls) == 5
    assert result.hops_attempted == 5
    assert result.tool_calls_dispatched == 5
    assert result.observations[-1].status is ObservationStatus.HOP_BUDGET_EXHAUSTED


@pytest.mark.asyncio
async def test_shared_deadline_is_not_reset_per_operation() -> None:
    toolbox = FakeToolbox()
    toolbox.delay = 0.14
    actions = [
        PlannerAction(
            thought="first",
            tool="get_recent_error_events",
            arguments={"source": "checkout-api", "limit": 1},
        ),
        PlannerAction(
            thought="second",
            tool="get_recent_error_events",
            arguments={"source": "checkout-api", "limit": 2},
        ),
    ]
    started = asyncio.get_running_loop().time()
    result = await run(
        ScriptedPlanner(actions),
        toolbox,
        deadline_seconds=0.2,
        tool_timeout_seconds=0.2,
    )
    elapsed = asyncio.get_running_loop().time() - started
    assert elapsed < 0.6
    assert result.timed_out
    assert result.status is InvestigationStatus.TIMEOUT
    assert result.observations[-1].status is ObservationStatus.TOOL_TIMEOUT


@pytest.mark.asyncio
async def test_tool_error_is_preserved_and_report_is_graceful() -> None:
    toolbox = FakeToolbox()
    toolbox.outcome = ToolCallOutcome(
        is_error=True,
        structured=None,
        text="Error executing tool: dependency_unavailable: Kafka is down",
    )
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="kafka",
                tool="get_kafka_consumer_lag",
                arguments={"consumer_group": "ingestion-service-consumer"},
            ),
            PlannerAction(thought="done", report=report("S1")),
        ]
    )
    result = await run(planner, toolbox)
    assert result.observations[0].status is ObservationStatus.TOOL_UNAVAILABLE
    assert result.report.root_cause_status == "not_confirmed"
    assert result.report.suggested_next_checks


@pytest.mark.asyncio
async def test_large_observation_is_truncated_and_marked() -> None:
    toolbox = FakeToolbox()
    toolbox.outcome = ToolCallOutcome(
        is_error=False,
        structured={"observed_at": NOW.isoformat(), "events": [{"blob": "x" * 5000}]},
        text="",
    )
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="big",
                tool="get_recent_error_events",
                arguments={"source": "checkout-api", "limit": 10},
            ),
            PlannerAction(thought="done", report=report("E1")),
        ]
    )
    result = await run(planner, toolbox, max_observation_chars=500)
    observation = result.observations[0]
    assert observation.truncated
    assert observation.payload is None
    assert observation.message == "observation truncated to the configured bound"
    assert len(observation.preview) <= 515
    assert result.prompt_truncated


@pytest.mark.asyncio
async def test_planner_error_returns_incomplete_report() -> None:
    result = await run(ErrorPlanner(), FakeToolbox())
    assert result.status is InvestigationStatus.PLANNER_ERROR
    assert result.report.root_cause_status == "not_confirmed"
    assert result.report.uncertainty
    assert result.report.suggested_next_checks
    assert not result.timed_out


@pytest.mark.asyncio
async def test_deadline_expiry_before_final_report() -> None:
    result = await run(
        SlowPlanner(0.2), FakeToolbox(), deadline_seconds=0.05, tool_timeout_seconds=0.05
    )
    assert result.status is InvestigationStatus.TIMEOUT
    assert result.timed_out
    assert result.hops_attempted == 0


@pytest.mark.asyncio
async def test_confirmed_root_cause_with_only_runbook_evidence_is_downgraded() -> None:
    planner = ScriptedPlanner(
        [PlannerAction(thought="claim", report=report("S1", root_cause="confirmed"))]
    )
    result = await run(planner, FakeToolbox())
    assert result.report.root_cause_status == "not_confirmed"
    assert "root cause confirmation required tool evidence" in result.limitations


@pytest.mark.asyncio
async def test_unknown_evidence_id_rejects_final_report() -> None:
    planner = ScriptedPlanner([PlannerAction(thought="claim", report=report("E99"))])
    result = await run(planner, FakeToolbox())
    assert result.status is InvestigationStatus.PLANNER_ERROR
    assert result.report.root_cause_status == "not_confirmed"


@pytest.mark.asyncio
async def test_final_report_fills_required_uncertainty_and_next_checks() -> None:
    sparse = InvestigationReport(
        summary="No conclusion was established.",
        root_cause_status="not_confirmed",
        findings=[],
        uncertainty=[],
        suggested_next_checks=[],
    )
    planner = ScriptedPlanner([PlannerAction(thought="sparse", report=sparse)])
    result = await run(planner, FakeToolbox())
    assert result.report.findings
    assert result.report.uncertainty
    assert result.report.suggested_next_checks
    assert result.report.root_cause_status == "not_confirmed"


@pytest.mark.asyncio
async def test_empty_tool_result_is_no_data_not_unavailable() -> None:
    toolbox = FakeToolbox()
    toolbox.outcome = ToolCallOutcome(
        is_error=False,
        structured={"observed_at": NOW.isoformat(), "events": [], "source": {"name": "fixture"}},
        text="",
    )
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="errors",
                tool="get_recent_error_events",
                arguments={"source": "checkout-api", "limit": 10},
            ),
            PlannerAction(thought="done", report=report("E1")),
        ]
    )
    result = await run(planner, toolbox)
    assert result.observations[0].status is ObservationStatus.OK
    assert result.observations[0].message == "no matching data"


@pytest.mark.asyncio
async def test_empty_tool_evidence_cannot_confirm_a_root_cause() -> None:
    toolbox = FakeToolbox()
    toolbox.outcome = ToolCallOutcome(
        is_error=False,
        structured={"observed_at": NOW.isoformat(), "events": [], "source": {"name": "fixture"}},
        text="",
    )
    planner = ScriptedPlanner(
        [
            PlannerAction(
                thought="errors",
                tool="get_recent_error_events",
                arguments={"source": "checkout-api", "limit": 10},
            ),
            PlannerAction(thought="claim", report=report("E1", root_cause="confirmed")),
        ]
    )
    result = await run(planner, toolbox)
    assert result.report.root_cause_status == "not_confirmed"
    assert "root cause confirmation required tool evidence" in result.limitations


def planner_state() -> PlannerState:
    return PlannerState(
        run_id="run-test",
        request=incident(),
        tenant_id="tenant-alpha",
        context=context_bundle(),
        retrieved_at=NOW,
        tools=tool_specs(),
        observations=(),
        hops_used=0,
        max_hops=5,
        remaining_seconds=10.0,
        final_required=False,
    )


@pytest.mark.asyncio
async def test_provider_planner_returns_one_strict_tool_action() -> None:
    provider = MockProvider(
        response_text=(
            '{"thought":"check errors","tool":"get_recent_error_events",'
            '"arguments":{"source":"checkout-api","limit":2}}'
        )
    )
    action = await ProviderReActPlanner(provider).next_action(
        planner_state(), deadline=asyncio.get_running_loop().time() + 10
    )
    assert provider.calls == 1
    assert action.tool == "get_recent_error_events"
    assert action.arguments == {"source": "checkout-api", "limit": 2}


@pytest.mark.asyncio
async def test_provider_planner_rejects_malformed_json() -> None:
    provider = MockProvider(response_text="this is not JSON")
    with pytest.raises(PlannerProtocolError):
        await ProviderReActPlanner(provider).next_action(
            planner_state(), deadline=asyncio.get_running_loop().time() + 10
        )
