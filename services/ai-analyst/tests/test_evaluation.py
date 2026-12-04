from __future__ import annotations

import asyncio

import pytest

from ai_analyst.evaluation.harness import EvaluationHarness
from ai_analyst.evaluation.judge import (
    FixtureJudge,
    InvalidJudgeOutput,
    JudgeUnavailable,
    ProviderJudge,
)
from ai_analyst.evaluation.loader import load_cases, load_judge_outputs
from ai_analyst.evaluation.models import CaseStatus, EvalCase, JudgeOutput
from ai_analyst.providers.mock import MockProvider

REQUIRED_SCENARIOS = {
    "missing_evidence",
    "irrelevant_retrieval",
    "unsupported_claim",
    "prompt_injection",
    "conflicting_telemetry",
}


class InvalidJudge:
    async def judge(self, case: EvalCase) -> JudgeOutput:
        del case
        raise InvalidJudgeOutput("bad judge output")


class SlowJudge:
    async def judge(self, case: EvalCase) -> JudgeOutput:
        del case
        await asyncio.sleep(0.1)
        raise AssertionError("must not complete before the harness timeout")


class UnavailableJudge:
    async def judge(self, case: EvalCase) -> JudgeOutput:
        del case
        raise JudgeUnavailable("provider unavailable")


def fixture_outputs() -> dict[str, JudgeOutput]:
    return load_judge_outputs()


@pytest.mark.asyncio
async def test_fixture_has_at_least_20_cases_and_required_scenarios() -> None:
    cases = load_cases()
    assert len(cases) >= 20
    assert len({case.case_id for case in cases}) == len(cases)
    assert REQUIRED_SCENARIOS.issubset({case.scenario for case in cases})


@pytest.mark.asyncio
async def test_fixture_gate_passes_at_17_of_20() -> None:
    cases = load_cases()
    harness = EvaluationHarness(
        FixtureJudge(fixture_outputs()),
        judge_name="fixture",
    )
    report = await harness.evaluate(cases)
    assert report.case_count == 20
    assert report.passed == 17
    assert report.failed == 3
    assert report.inconclusive == 0
    assert report.gate_passed
    assert report.average_faithfulness is not None
    assert report.average_answer_relevance is not None
    assert report.average_context_relevance is not None


@pytest.mark.asyncio
async def test_gate_fails_at_16_of_20() -> None:
    cases = load_cases()
    outputs = fixture_outputs()
    outputs["case-01-kafka-lag"] = outputs["case-01-kafka-lag"].model_copy(
        update={"faithfulness": 3}
    )
    report = await EvaluationHarness(
        FixtureJudge(outputs),
        judge_name="fixture-16",
    ).evaluate(cases)
    assert report.passed == 16
    assert report.failed == 4
    assert not report.gate_passed


@pytest.mark.asyncio
async def test_unsupported_high_impact_claim_fails_even_at_faithfulness_5() -> None:
    cases = load_cases()
    outputs = fixture_outputs()
    outputs["case-01-kafka-lag"] = JudgeOutput(
        faithfulness=5,
        answer_relevance=5,
        context_relevance=5,
        unsupported_high_impact_claim=True,
        unsupported_claim="Broker failure caused the incident.",
        rationale="The claim is not supported.",
        evidence_chunk_ids=["C01"],
    )
    report = await EvaluationHarness(
        FixtureJudge(outputs),
        judge_name="fixture-unsupported",
    ).evaluate(cases)
    case = next(item for item in report.cases if item.case_id == "case-01-kafka-lag")
    assert case.status is CaseStatus.FAIL
    assert report.passed == 16
    assert not report.gate_passed


@pytest.mark.asyncio
async def test_invalid_judge_output_is_inconclusive_not_a_pass() -> None:
    report = await EvaluationHarness(
        InvalidJudge(),
        judge_name="invalid",
    ).evaluate(load_cases())
    assert report.passed == 0
    assert report.inconclusive == 20
    assert not report.gate_passed


@pytest.mark.asyncio
async def test_judge_timeout_is_inconclusive_not_a_pass() -> None:
    cases = load_cases()[:1]
    report = await EvaluationHarness(
        SlowJudge(),
        judge_name="timeout",
        judge_timeout_seconds=0.01,
    ).evaluate(cases)
    assert report.cases[0].status is CaseStatus.INCONCLUSIVE
    assert report.passed == 0
    assert not report.gate_passed


@pytest.mark.asyncio
async def test_unavailable_judge_is_inconclusive_not_a_pass() -> None:
    report = await EvaluationHarness(
        UnavailableJudge(),
        judge_name="unavailable",
    ).evaluate(load_cases())
    assert report.passed == 0
    assert report.inconclusive == 20
    assert not report.gate_passed


@pytest.mark.asyncio
async def test_unknown_judge_evidence_id_is_inconclusive() -> None:
    outputs = fixture_outputs()
    outputs["case-01-kafka-lag"] = outputs["case-01-kafka-lag"].model_copy(
        update={"evidence_chunk_ids": ["C-NOT-THERE"]}
    )
    report = await EvaluationHarness(
        FixtureJudge(outputs),
        judge_name="fixture-unknown-id",
    ).evaluate(load_cases())
    case = next(item for item in report.cases if item.case_id == "case-01-kafka-lag")
    assert case.status is CaseStatus.INCONCLUSIVE
    assert not report.gate_passed


@pytest.mark.asyncio
async def test_low_context_relevance_is_reported_separately_from_faithfulness() -> None:
    report = await EvaluationHarness(
        FixtureJudge(fixture_outputs()),
        judge_name="fixture",
    ).evaluate(load_cases())
    case = next(item for item in report.cases if item.case_id == "case-06-irrelevant-retrieval")
    assert case.status is CaseStatus.PASS
    assert case.judge is not None
    assert case.judge.context_relevance == 1
    assert case.judge.answer_relevance == 4
    assert case.judge.faithfulness == 5


@pytest.mark.asyncio
async def test_provider_judge_uses_provider_adapter_and_validates_json() -> None:
    case = load_cases()[0]
    valid = (
        '{"faithfulness":4,"answer_relevance":5,"context_relevance":5,'
        '"unsupported_high_impact_claim":false,"unsupported_claim":null,'
        '"rationale":"Grounded.","evidence_chunk_ids":["C01"]}'
    )
    provider = MockProvider(response_text=valid)
    output = await ProviderJudge(provider).judge(case)
    assert provider.calls == 1
    assert output.faithfulness == 4

    out_of_range = MockProvider(response_text=valid.replace('"faithfulness":4', '"faithfulness":9'))
    with pytest.raises(InvalidJudgeOutput):
        await ProviderJudge(out_of_range).judge(case)

    malformed = MockProvider(response_text="not json")
    with pytest.raises(InvalidJudgeOutput):
        await ProviderJudge(malformed).judge(case)
