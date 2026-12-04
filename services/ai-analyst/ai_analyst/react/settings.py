"""Budgets for the bounded ReAct incident investigator."""

from __future__ import annotations

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ReActSettings(BaseSettings):
    """Hard limits for one investigation run.

    The defaults are the Day 12 limits, not production service-level
    objectives. Tests may lower the wall-clock budget but cannot raise it.
    """

    model_config = SettingsConfigDict(
        env_prefix="AI_ANALYST_REACT_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
    )

    max_tool_hops: int = Field(default=5, ge=1, le=5)
    deadline_seconds: float = Field(default=15.0, gt=0, le=15.0)
    tool_timeout_seconds: float = Field(default=3.0, gt=0, le=15.0)
    planner_max_output_tokens: int = Field(default=1024, ge=64, le=2048)
    planner_temperature: float = Field(default=0.0, ge=0.0, le=1.0)
    max_observation_chars: int = Field(default=4000, ge=500, le=16_000)
    max_prompt_chars: int = Field(default=24_000, ge=4000, le=48_000)
    max_tools: int = Field(default=8, ge=1, le=32)

    @model_validator(mode="after")
    def _tool_timeout_fits_deadline(self) -> ReActSettings:
        if self.tool_timeout_seconds > self.deadline_seconds:
            raise ValueError("tool timeout must not exceed the shared run deadline")
        return self
