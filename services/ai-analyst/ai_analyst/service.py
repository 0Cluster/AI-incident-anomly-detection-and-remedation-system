"""Analysis orchestration: retrieval -> bounded context -> provider -> SSE."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence

from ai_analyst.concurrency import ProviderConcurrencyLimiter, ProviderSlot
from ai_analyst.config import Settings
from ai_analyst.context import TokenEstimator, assemble_context, build_query_text
from ai_analyst.errors import (
    ClientDisconnected,
    ProviderBusy,
    ProviderError,
    RequestTimeout,
)
from ai_analyst.models import (
    AuthContext,
    IncidentAnalysisRequest,
    PreparedAnalysis,
    ProviderUsage,
    SourceRef,
    UsageRecord,
)
from ai_analyst.providers.base import (
    LLMProvider,
    LLMRequest,
    ProviderEvent,
    StreamDone,
    TokenDelta,
    UsageReported,
)
from ai_analyst.quota import QuotaManager, QuotaReservation
from ai_analyst.retrieval import RunbookRetriever
from ai_analyst.sse import format_sse
from ai_analyst.telemetry import Metrics, elapsed_ms, tenant_hash
from ai_analyst.usage import finalize_usage

logger = logging.getLogger(__name__)

_INSUFFICIENT_MESSAGE = (
    "Insufficient evidence: no tenant-accessible runbook chunks matched this incident. "
    "I cannot provide a grounded diagnosis or cite a runbook."
)


def cited_source_ids(output_text: str, sources: Sequence[SourceRef]) -> list[str]:
    """Return only the allowed source IDs the generated text actually cites."""

    return [source.source_id for source in sources if f"[{source.source_id}]" in output_text]


class AnalysisService:
    def __init__(
        self,
        settings: Settings,
        retriever: RunbookRetriever,
        provider: LLMProvider,
        quota: QuotaManager,
        metrics: Metrics,
        estimator: TokenEstimator | None = None,
    ) -> None:
        self._settings = settings
        self._retriever = retriever
        self._provider = provider
        self._quota = quota
        self._metrics = metrics
        self._estimator = estimator or TokenEstimator()
        self._limiter = ProviderConcurrencyLimiter(
            settings.provider_max_concurrency,
            settings.provider_queue_wait_seconds,
        )

    async def ready(self) -> bool:
        return await self._retriever.ready()

    async def prepare(
        self,
        request: IncidentAnalysisRequest,
        auth: AuthContext,
        request_id: str,
    ) -> PreparedAnalysis:
        started_at = time.perf_counter()
        max_output_tokens = request.max_output_tokens or self._settings.max_output_tokens
        query_text = build_query_text(request)
        retrieval = await self._retriever.retrieve(auth.tenant_id, query_text)
        self._metrics.retrieval(retrieval.mode, retrieval.branch_status)
        context = assemble_context(
            request,
            retrieval.sources,
            self._settings,
            max_output_tokens=max_output_tokens,
            estimator=self._estimator,
        )
        if context.insufficient:
            return PreparedAnalysis(
                request_id=request_id,
                request=request,
                auth=auth,
                retrieval=retrieval,
                context=context,
                provider_stream=None,
                provider_slot=None,
                quota_reservation=None,
                insufficient=True,
                started_at=started_at,
                max_output_tokens=max_output_tokens,
            )

        reservation: QuotaReservation | None = await self._quota.reserve(
            auth.tenant_id,
            context.estimated_prompt_tokens + max_output_tokens,
        )
        slot: ProviderSlot | None = None
        provider_request = LLMRequest(
            messages=context.messages,
            max_output_tokens=max_output_tokens,
            temperature=self._settings.llm_temperature,
            request_id=request_id,
            tenant_id=auth.tenant_id,
        )
        try:
            slot = await self._limiter.acquire()
            stream = await self._provider.start_stream(provider_request)
        except ProviderBusy:
            await self._quota.refund(reservation)
            raise
        except asyncio.CancelledError:
            # A request timeout or client disconnect can cancel preparation
            # after the quota reservation or semaphore acquisition. Release
            # both before propagating cancellation.
            if slot is not None:
                slot.release()
            await self._quota.refund(reservation)
            raise
        except ProviderError as exc:
            if slot is not None:
                slot.release()
            await self._quota.refund(reservation)
            self._metrics.provider_error(exc.category)
            logger.warning(
                "provider failed before response headers",
                extra={
                    "event": "provider_preheader_error",
                    "request_id": request_id,
                    "tenant_hash": tenant_hash(auth.tenant_id),
                    "provider": self._provider.provider_name,
                    "provider_error_category": exc.category,
                },
            )
            raise
        except Exception as exc:  # noqa: BLE001 - mapped to a safe provider error
            if slot is not None:
                slot.release()
            await self._quota.refund(reservation)
            self._metrics.provider_error("provider_internal")
            logger.exception(
                "unexpected provider start failure",
                extra={
                    "event": "provider_preheader_internal_error",
                    "request_id": request_id,
                    "tenant_hash": tenant_hash(auth.tenant_id),
                    "provider": self._provider.provider_name,
                },
            )
            raise ProviderError("provider_internal") from exc

        return PreparedAnalysis(
            request_id=request_id,
            request=request,
            auth=auth,
            retrieval=retrieval,
            context=context,
            provider_stream=stream,
            provider_slot=slot,
            quota_reservation=reservation,
            insufficient=False,
            started_at=started_at,
            max_output_tokens=max_output_tokens,
        )

    async def stream(
        self,
        prepared: PreparedAnalysis,
        *,
        is_disconnected: Callable[[], Awaitable[bool]],
    ) -> AsyncIterator[str]:
        first_token_at: float | None = None
        output_parts: list[str] = []
        provider_usage: ProviderUsage | None = None
        finish_reason = "stop"
        settled = False
        event_iterator: AsyncIterator[ProviderEvent] | None = None

        try:
            if await is_disconnected():
                return

            yield format_sse(
                "meta",
                {
                    "request_id": prepared.request_id,
                    "stream_version": "1",
                    "provider": self._provider.provider_name,
                    "model": self._provider.model_id,
                    "retrieval_mode": prepared.retrieval.mode,
                    "degraded": prepared.retrieval.degraded,
                    "branch_status": prepared.retrieval.branch_status,
                    "sources": [source.metadata() for source in prepared.context.sources],
                    "allowed_citations": [source.source_id for source in prepared.context.sources],
                    "estimated_prompt_tokens": prepared.context.estimated_prompt_tokens,
                    "max_output_tokens": prepared.max_output_tokens,
                    "context_truncated": prepared.context.truncated,
                },
            )

            if prepared.insufficient:
                output_parts.append(_INSUFFICIENT_MESSAGE)
                yield format_sse("token", {"text": _INSUFFICIENT_MESSAGE})
                usage = finalize_usage(
                    provider_usage=None,
                    context_estimated_input_tokens=0,
                    output_text=_INSUFFICIENT_MESSAGE,
                    settings=self._settings,
                    estimator=self._estimator,
                )
                yield format_sse("usage", usage.as_event_data(prepared.request_id))
                yield format_sse(
                    "done",
                    {
                        "request_id": prepared.request_id,
                        "finish_reason": "insufficient_evidence",
                        "citations": [],
                        "retrieval_mode": "insufficient_evidence",
                        "degraded": prepared.retrieval.degraded,
                        "duration_ms": elapsed_ms(prepared.started_at),
                    },
                )
                self._metrics.request("insufficient_evidence")
                self._metrics.usage(
                    usage.status.value,
                    usage.input_tokens,
                    usage.output_tokens,
                )
                self._log_completion(
                    prepared,
                    usage,
                    finish_reason="insufficient_evidence",
                    ttft_ms=None,
                )
                return

            if prepared.provider_stream is None:
                raise ProviderError("provider_internal")

            event_iterator = prepared.provider_stream.events().__aiter__()
            while True:
                remaining = self._settings.request_timeout_seconds - (
                    time.perf_counter() - prepared.started_at
                )
                if remaining <= 0:
                    raise RequestTimeout("request deadline exceeded")
                try:
                    async with asyncio.timeout(remaining):
                        event = await anext(event_iterator)
                except StopAsyncIteration:
                    break
                except TimeoutError as exc:
                    raise RequestTimeout("request deadline exceeded") from exc
                if await is_disconnected():
                    raise ClientDisconnected("client disconnected")
                if isinstance(event, TokenDelta):
                    if first_token_at is None:
                        first_token_at = time.perf_counter()
                        self._metrics.ttft(first_token_at - prepared.started_at)
                    output_parts.append(event.text)
                    yield format_sse("token", {"text": event.text})
                elif isinstance(event, UsageReported):
                    provider_usage = event.usage
                elif isinstance(event, StreamDone):
                    finish_reason = event.finish_reason

            output_text = "".join(output_parts)
            usage = finalize_usage(
                provider_usage=provider_usage,
                context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                output_text=output_text,
                settings=self._settings,
                estimator=self._estimator,
            )
            await self._quota.settle(prepared.quota_reservation, usage.total_tokens or 0)
            settled = True
            yield format_sse("usage", usage.as_event_data(prepared.request_id))
            yield format_sse(
                "done",
                {
                    "request_id": prepared.request_id,
                    "finish_reason": finish_reason,
                    "citations": cited_source_ids(output_text, prepared.context.sources),
                    "retrieval_mode": prepared.retrieval.mode,
                    "degraded": prepared.retrieval.degraded,
                    "duration_ms": elapsed_ms(prepared.started_at),
                },
            )
            self._metrics.request("completed")
            self._metrics.usage(usage.status.value, usage.input_tokens, usage.output_tokens)
            self._metrics.duration(time.perf_counter() - prepared.started_at)
            self._log_completion(
                prepared,
                usage,
                finish_reason=finish_reason,
                ttft_ms=(
                    int((first_token_at - prepared.started_at) * 1000)
                    if first_token_at is not None
                    else None
                ),
            )

        except ClientDisconnected:
            self._metrics.cancellation()
            logger.info(
                "analysis cancelled by client disconnect",
                extra={
                    "event": "analysis_cancelled",
                    "request_id": prepared.request_id,
                    "tenant_hash": tenant_hash(prepared.auth.tenant_id),
                    "duration_ms": elapsed_ms(prepared.started_at),
                    "partial_output": bool(output_parts),
                },
            )
            usage = finalize_usage(
                provider_usage=provider_usage,
                context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                output_text="".join(output_parts),
                settings=self._settings,
                estimator=self._estimator,
                interrupted=True,
            )
            if not settled:
                await self._quota.settle(prepared.quota_reservation, usage.total_tokens or 0)
                settled = True
            self._metrics.usage(usage.status.value, usage.input_tokens, usage.output_tokens)

        except asyncio.CancelledError:
            self._metrics.cancellation()
            logger.info(
                "analysis cancelled by server task",
                extra={
                    "event": "analysis_cancelled",
                    "request_id": prepared.request_id,
                    "tenant_hash": tenant_hash(prepared.auth.tenant_id),
                    "duration_ms": elapsed_ms(prepared.started_at),
                },
            )
            usage = finalize_usage(
                provider_usage=provider_usage,
                context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                output_text="".join(output_parts),
                settings=self._settings,
                estimator=self._estimator,
                interrupted=True,
            )
            if not settled:
                await self._quota.settle(prepared.quota_reservation, usage.total_tokens or 0)
                settled = True
            raise

        except ProviderError as exc:
            self._metrics.provider_error(exc.category)
            self._metrics.request("provider_error")
            logger.warning(
                "provider failed after response headers",
                extra={
                    "event": "provider_stream_error",
                    "request_id": prepared.request_id,
                    "tenant_hash": tenant_hash(prepared.auth.tenant_id),
                    "provider": self._provider.provider_name,
                    "provider_error_category": exc.category,
                    "duration_ms": elapsed_ms(prepared.started_at),
                    "partial_output": bool(output_parts),
                },
            )
            usage = finalize_usage(
                provider_usage=provider_usage,
                context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                output_text="".join(output_parts),
                settings=self._settings,
                estimator=self._estimator,
                interrupted=True,
            )
            if not settled:
                await self._quota.settle(prepared.quota_reservation, usage.total_tokens or 0)
                settled = True
            yield format_sse("usage", usage.as_event_data(prepared.request_id))
            yield format_sse(
                "error",
                {
                    "request_id": prepared.request_id,
                    "code": "provider_error",
                    "message": "The model provider failed after the stream started.",
                    "retryable": exc.category in {"provider_rate_limit", "provider_timeout"},
                    "partial_output": bool(output_parts),
                },
            )
            self._metrics.usage(usage.status.value, usage.input_tokens, usage.output_tokens)

        except RequestTimeout:
            self._metrics.request("timeout")
            logger.warning(
                "analysis request deadline exceeded",
                extra={
                    "event": "analysis_timeout",
                    "request_id": prepared.request_id,
                    "tenant_hash": tenant_hash(prepared.auth.tenant_id),
                    "duration_ms": elapsed_ms(prepared.started_at),
                },
            )
            usage = finalize_usage(
                provider_usage=provider_usage,
                context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                output_text="".join(output_parts),
                settings=self._settings,
                estimator=self._estimator,
                interrupted=True,
            )
            if not settled:
                await self._quota.settle(prepared.quota_reservation, usage.total_tokens or 0)
                settled = True
            yield format_sse("usage", usage.as_event_data(prepared.request_id))
            yield format_sse(
                "error",
                {
                    "request_id": prepared.request_id,
                    "code": "request_timeout",
                    "message": "The analysis request exceeded its deadline.",
                    "retryable": True,
                    "partial_output": bool(output_parts),
                },
            )
            self._metrics.usage(usage.status.value, usage.input_tokens, usage.output_tokens)

        except Exception as exc:  # noqa: BLE001 - safe terminal event
            self._metrics.request("internal_error")
            logger.exception(
                "unexpected analysis failure",
                extra={
                    "event": "analysis_internal_error",
                    "request_id": prepared.request_id,
                    "tenant_hash": tenant_hash(prepared.auth.tenant_id),
                    "error_type": type(exc).__name__,
                },
            )
            usage = finalize_usage(
                provider_usage=provider_usage,
                context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                output_text="".join(output_parts),
                settings=self._settings,
                estimator=self._estimator,
                interrupted=True,
            )
            if not settled:
                await self._quota.settle(prepared.quota_reservation, usage.total_tokens or 0)
                settled = True
            yield format_sse("usage", usage.as_event_data(prepared.request_id))
            yield format_sse(
                "error",
                {
                    "request_id": prepared.request_id,
                    "code": "internal_error",
                    "message": "The analysis stream failed safely.",
                    "retryable": False,
                    "partial_output": bool(output_parts),
                },
            )

        finally:
            if not settled:
                # A stream that never reached normal completion still consumed
                # the reserved worst-case budget; settle with the preflight
                # estimate rather than silently refunding it.
                estimated = finalize_usage(
                    provider_usage=provider_usage,
                    context_estimated_input_tokens=prepared.context.estimated_prompt_tokens,
                    output_text="".join(output_parts),
                    settings=self._settings,
                    estimator=self._estimator,
                    interrupted=True,
                )
                await self._quota.settle(
                    prepared.quota_reservation,
                    estimated.total_tokens or 0,
                )
            if event_iterator is not None:
                close_iterator = getattr(event_iterator, "aclose", None)
                if close_iterator is not None:
                    try:
                        await close_iterator()
                    except Exception:  # noqa: BLE001 - cleanup is best effort
                        logger.exception(
                            "provider event iterator close failed",
                            extra={
                                "event": "provider_event_iterator_close_failed",
                                "request_id": prepared.request_id,
                            },
                        )
            stream = prepared.provider_stream
            if stream is not None:
                try:
                    await stream.aclose()
                except Exception:  # noqa: BLE001 - cleanup is best effort
                    logger.exception(
                        "provider stream close failed",
                        extra={
                            "event": "provider_stream_close_failed",
                            "request_id": prepared.request_id,
                        },
                    )
            slot = prepared.provider_slot
            if isinstance(slot, ProviderSlot):
                slot.release()

    def _log_completion(
        self,
        prepared: PreparedAnalysis,
        usage: UsageRecord,
        *,
        finish_reason: str,
        ttft_ms: int | None,
    ) -> None:
        logger.info(
            "analysis stream completed",
            extra={
                "event": "analysis_completed",
                "request_id": prepared.request_id,
                "tenant_hash": tenant_hash(prepared.auth.tenant_id),
                "provider": self._provider.provider_name,
                "model": self._provider.model_id,
                "retrieval_mode": prepared.retrieval.mode,
                "degraded": prepared.retrieval.degraded,
                "source_ids": [source.source_id for source in prepared.context.sources],
                "runbook_ids": [source.runbook_id for source in prepared.context.sources],
                "ttft_ms": ttft_ms,
                "duration_ms": elapsed_ms(prepared.started_at),
                "usage_status": usage.status.value,
                "usage_source": usage.source,
                "input_tokens": usage.input_tokens,
                "output_tokens": usage.output_tokens,
                "cost_usd": usage.cost_usd,
                "cost_status": usage.cost_status,
                "price_version": usage.price_version,
                "finish_reason": finish_reason,
                "provider_error_category": None,
            },
        )
