"""Incident -> existing RAG context -> bounded ReAct -> MCP tool evidence."""

from __future__ import annotations

from datetime import UTC, datetime

from ai_analyst.config import Settings
from ai_analyst.context import TokenEstimator, assemble_context, build_query_text
from ai_analyst.models import AuthContext, IncidentAnalysisRequest
from ai_analyst.react.models import InvestigationRun
from ai_analyst.react.runtime import InvestigationInput, ReActRuntime
from ai_analyst.react.settings import ReActSettings
from ai_analyst.retrieval import RunbookRetriever


class IncidentInvestigator:
    """Compose the existing retriever/context builder with the ReAct runtime."""

    def __init__(
        self,
        settings: Settings,
        react_settings: ReActSettings,
        retriever: RunbookRetriever,
        runtime: ReActRuntime,
        estimator: TokenEstimator | None = None,
    ) -> None:
        self._settings = settings
        self._react_settings = react_settings
        self._retriever = retriever
        self._runtime = runtime
        self._estimator = estimator or TokenEstimator()

    async def investigate(
        self,
        request: IncidentAnalysisRequest,
        auth: AuthContext,
    ) -> InvestigationRun:
        query_text = build_query_text(request)
        retrieval = await self._retriever.retrieve(auth.tenant_id, query_text)
        context = assemble_context(
            request,
            retrieval.sources,
            self._settings,
            max_output_tokens=min(
                self._settings.max_output_tokens,
                self._react_settings.planner_max_output_tokens,
            ),
            estimator=self._estimator,
        )
        retrieved_at = datetime.now(UTC)
        run = await self._runtime.run(
            InvestigationInput(
                request=request,
                auth=auth,
                context=context,
                retrieved_at=retrieved_at,
            )
        )
        return run.model_copy(
            update={
                "retrieval_mode": retrieval.mode,
                "retrieval_degraded": retrieval.degraded,
            }
        )
