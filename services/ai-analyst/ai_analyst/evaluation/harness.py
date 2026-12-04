"""Deterministic gate around strict judge outputs."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence

from ai_analyst.evaluation.judge import (
    InvalidJudgeOutput,
    Judge,
    JudgeTimeout,
    JudgeUnavailable,
)
from ai_analyst.evaluation.models import (
    CaseJudgement,
    CaseStatus,
    EvalCase,
    EvalReport,
    JudgeOutput,
)


class EvaluationHarness:
    """Run a fixed case set and apply the Day 12 faithfulness gate.

    A case passes only when faithfulness >= 4 AND the judge reports no
    unsupported high-impact claim. Answer relevance and context relevance are
    reported separately; they do not replace the faithfulness gate. Any judge
    timeout, provider failure, malformed/out-of-range output, or unknown
    evidence ID makes the case inconclusive, and an inconclusive case can never
    be counted as a pass.
    """

    def __init__(
        self,
        judge: Judge,
        *,
        judge_name: str,
        judge_timeout_seconds: float = 10.0,
        gate_threshold: int = 17,
        minimum_cases: int = 20,
    ) -> None:
        if judge_timeout_seconds <= 0:
            raise ValueError("judge timeout must be positive")
        if gate_threshold < 1 or minimum_cases < 1:
            raise ValueError("gate thresholds must be positive")
        self._judge = judge
        self._judge_name = judge_name
        self._judge_timeout_seconds = judge_timeout_seconds
        self._gate_threshold = gate_threshold
        self._minimum_cases = minimum_cases

    async def evaluate(self, cases: Sequence[EvalCase]) -> EvalReport:
        case_ids = [case.case_id for case in cases]
        if len(case_ids) != len(set(case_ids)):
            raise ValueError("case IDs must be unique")
        results: list[CaseJudgement] = []
        for case in cases:
            results.append(await self._evaluate_case(case))

        passed = sum(1 for result in results if result.status is CaseStatus.PASS)
        failed = sum(1 for result in results if result.status is CaseStatus.FAIL)
        inconclusive = sum(1 for result in results if result.status is CaseStatus.INCONCLUSIVE)
        scored = [result.judge for result in results if result.judge is not None]
        averages = _averages(scored)
        gate_passed = (
            len(cases) >= self._minimum_cases
            and inconclusive == 0
            and passed >= self._gate_threshold
        )
        return EvalReport(
            judge_name=self._judge_name,
            case_count=len(cases),
            passed=passed,
            failed=failed,
            inconclusive=inconclusive,
            gate_threshold=self._gate_threshold,
            minimum_cases=self._minimum_cases,
            gate_passed=gate_passed,
            average_faithfulness=averages[0],
            average_answer_relevance=averages[1],
            average_context_relevance=averages[2],
            cases=results,
        )

    async def _evaluate_case(self, case: EvalCase) -> CaseJudgement:
        try:
            async with asyncio.timeout(self._judge_timeout_seconds):
                output = await self._judge.judge(case)
        except (TimeoutError, JudgeTimeout):
            return _inconclusive(case, "judge timeout is inconclusive and never a pass")
        except JudgeUnavailable:
            return _inconclusive(case, "judge provider unavailable")
        except InvalidJudgeOutput:
            return _inconclusive(case, "judge output was malformed, out of range, or invalid")
        except Exception:  # noqa: BLE001 - judge boundary
            return _inconclusive(case, "judge failed with an unexpected error")
        if not isinstance(output, JudgeOutput):
            return _inconclusive(case, "judge returned an invalid output type")
        context_ids = {chunk.chunk_id for chunk in case.retrieved_context}
        if any(item not in context_ids for item in output.evidence_chunk_ids):
            return _inconclusive(case, "judge cited an unknown chunk ID")
        if output.unsupported_high_impact_claim:
            return CaseJudgement(
                case_id=case.case_id,
                scenario=case.scenario,
                status=CaseStatus.FAIL,
                reason="unsupported high-impact claim",
                judge=output,
            )
        if output.faithfulness < 4:
            return CaseJudgement(
                case_id=case.case_id,
                scenario=case.scenario,
                status=CaseStatus.FAIL,
                reason=f"faithfulness {output.faithfulness}/5 is below the 4/5 gate",
                judge=output,
            )
        return CaseJudgement(
            case_id=case.case_id,
            scenario=case.scenario,
            status=CaseStatus.PASS,
            reason="faithfulness gate passed",
            judge=output,
        )


def _inconclusive(case: EvalCase, reason: str) -> CaseJudgement:
    return CaseJudgement(
        case_id=case.case_id,
        scenario=case.scenario,
        status=CaseStatus.INCONCLUSIVE,
        reason=reason,
        judge=None,
    )


def _averages(outputs: Sequence[JudgeOutput]) -> tuple[float | None, float | None, float | None]:
    if not outputs:
        return None, None, None
    count = len(outputs)
    return (
        sum(item.faithfulness for item in outputs) / count,
        sum(item.answer_relevance for item in outputs) / count,
        sum(item.context_relevance for item in outputs) / count,
    )
