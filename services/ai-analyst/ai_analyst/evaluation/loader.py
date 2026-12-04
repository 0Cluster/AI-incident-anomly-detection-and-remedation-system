"""Load deterministic evaluation fixtures."""

from __future__ import annotations

import json
from pathlib import Path

from pydantic import TypeAdapter

from ai_analyst.evaluation.models import EvalCase, JudgeOutput

DEFAULT_CASES_PATH = Path(__file__).resolve().parents[2] / "data" / "eval" / "cases.json"
DEFAULT_JUDGE_OUTPUTS_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "eval" / "judge_outputs.json"
)

_EVAL_CASES = TypeAdapter(list[EvalCase])
_JUDGE_OUTPUTS = TypeAdapter(dict[str, JudgeOutput])


def load_cases(path: Path = DEFAULT_CASES_PATH) -> list[EvalCase]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    cases = _EVAL_CASES.validate_python(payload)
    if len(cases) < 20:
        raise ValueError("the evaluation fixture must contain at least 20 cases")
    return cases


def load_judge_outputs(path: Path = DEFAULT_JUDGE_OUTPUTS_PATH) -> dict[str, JudgeOutput]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    return _JUDGE_OUTPUTS.validate_python(payload)
