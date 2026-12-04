"""Run the deterministic RAG evaluation gate."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Sequence
from pathlib import Path

from ai_analyst.config import Settings
from ai_analyst.evaluation.harness import EvaluationHarness
from ai_analyst.evaluation.judge import FixtureJudge, Judge, ProviderJudge
from ai_analyst.evaluation.loader import (
    DEFAULT_CASES_PATH,
    DEFAULT_JUDGE_OUTPUTS_PATH,
    load_cases,
    load_judge_outputs,
)
from ai_analyst.providers import build_provider
from ai_analyst.telemetry import configure_logging


async def _run(
    *,
    judge_name: str,
    judge_timeout_seconds: float,
    cases_path: str,
    outputs_path: str,
) -> int:
    settings = Settings()
    configure_logging(settings.log_level)
    cases = load_cases(Path(cases_path))
    judge: Judge
    provider = None
    if judge_name == "provider":
        provider = build_provider(settings)
        judge = ProviderJudge(provider)
    else:
        judge = FixtureJudge(load_judge_outputs(Path(outputs_path)))
    try:
        harness = EvaluationHarness(
            judge,
            judge_name=judge_name,
            judge_timeout_seconds=judge_timeout_seconds,
        )
        report = await harness.evaluate(cases)
    finally:
        if provider is not None:
            await provider.aclose()
    print(report.model_dump_json(indent=2))
    return 0 if report.gate_passed else 1


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--judge", choices=("fixture", "provider"), default="fixture")
    parser.add_argument("--judge-timeout-seconds", type=float, default=10.0)
    parser.add_argument("--cases", default=str(DEFAULT_CASES_PATH))
    parser.add_argument("--judge-outputs", default=str(DEFAULT_JUDGE_OUTPUTS_PATH))
    args = parser.parse_args(argv)
    code = asyncio.run(
        _run(
            judge_name=args.judge,
            judge_timeout_seconds=args.judge_timeout_seconds,
            cases_path=args.cases,
            outputs_path=args.judge_outputs,
        )
    )
    raise SystemExit(code)


if __name__ == "__main__":
    main()
