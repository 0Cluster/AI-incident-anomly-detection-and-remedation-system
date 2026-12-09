"""FastAPI app factory, lifespan resources, and the Day 11 routes."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.responses import PlainTextResponse, StreamingResponse
from qdrant_client import AsyncQdrantClient

from ai_analyst.auth import authenticator_from_settings, get_auth_context
from ai_analyst.config import Settings
from ai_analyst.embeddings import build_embedding_provider
from ai_analyst.errors import (
    EmbeddingError,
    EmbeddingSchemaMismatch,
    ProviderBusy,
    ProviderError,
    QuotaExceeded,
    RetrievalUnavailable,
)
from ai_analyst.exporters import CompositeExporter, build_exporters
from ai_analyst.investigation_store import build_investigation_store, request_fingerprint
from ai_analyst.middleware import BodySizeLimitMiddleware, RequestIdMiddleware
from ai_analyst.models import AuthContext, IncidentAnalysisRequest
from ai_analyst.operations_api import InvestigationRequest, run_investigation
from ai_analyst.providers import build_provider
from ai_analyst.providers.base import LLMProvider
from ai_analyst.quota import QuotaManager, build_quota_manager
from ai_analyst.retrieval import RunbookRetriever
from ai_analyst.service import AnalysisService
from ai_analyst.service_evidence import build_service_mcp, fetch_service_evidence
from ai_analyst.sse import SSE_HEADERS
from ai_analyst.telemetry import Metrics, configure_logging
from ai_analyst.tracing import LocalExporter, TraceContext, WorkflowTracer

logger = logging.getLogger(__name__)

APP_VERSION = "0.1.0"


def _http_error(status_code: int, code: str, message: str, request_id: str) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail={"code": code, "message": message, "request_id": request_id},
    )


def _request_id(request: Request) -> str:
    return str(getattr(request.state, "request_id", "req_unknown"))


def create_app(
    settings: Settings,
    *,
    provider: LLMProvider | None = None,
    retriever: RunbookRetriever | None = None,
    quota: QuotaManager | None = None,
    metrics: Metrics | None = None,
) -> FastAPI:
    """Create the app.

    Injecting a provider and retriever keeps unit tests fully offline. A
    production-like app builds the Qdrant, embedding, provider, and optional
    Redis resources in the FastAPI lifespan.
    """

    if (provider is None) != (retriever is None):
        raise ValueError("provider and retriever must be injected together")
    configure_logging(settings.log_level)

    app = FastAPI(
        title="Project A AI Analyst",
        version=APP_VERSION,
        description=(
            "Read-only incident analysis with tenant-scoped dense + BM25 retrieval, "
            "RRF fusion, bounded source-attributed context, and SSE streaming."
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.authenticator = authenticator_from_settings(settings)
    app.state.metrics = metrics or Metrics()
    app.state.service = None
    app.state.quota = None
    app.state.investigation_store = build_investigation_store(settings)
    app.state.trace_exporters = build_exporters(settings)
    app.state.owned_closers = []

    if provider is not None and retriever is not None:
        quota_manager = quota or build_quota_manager(settings)
        app.state.quota = quota_manager
        app.state.service = AnalysisService(
            settings,
            retriever,
            provider,
            quota_manager,
            app.state.metrics,
        )
        if quota is None:
            app.state.owned_closers.append(quota_manager.close)

    app.add_middleware(BodySizeLimitMiddleware, max_bytes=settings.max_request_bytes)
    app.add_middleware(RequestIdMiddleware)

    @app.get("/healthz", tags=["operations"])
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "ai-analyst", "version": APP_VERSION}

    @app.get("/readyz", tags=["operations"])
    async def readyz(request: Request) -> PlainTextResponse:
        service: AnalysisService | None = request.app.state.service
        if service is None or not await service.ready():
            raise _http_error(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "not_ready",
                "The retrieval dependency is not ready.",
                _request_id(request),
            )
        return PlainTextResponse("ready\n")

    @app.get("/metrics", tags=["operations"])
    async def metrics_endpoint(request: Request) -> PlainTextResponse:
        metrics: Metrics = request.app.state.metrics
        return PlainTextResponse(
            metrics.render_prometheus(),
            media_type="text/plain; version=0.0.4",
        )

    @app.post(
        "/v1/operations/investigate",
        tags=["operations"],
        summary="Run the explicit investigation workflow with fixture ports",
    )
    async def investigate_operations(
        request: Request,
        body: InvestigationRequest,
        auth: Annotated[AuthContext, Depends(get_auth_context)],
    ) -> dict[str, object]:
        # Deterministic fixture ports only: no hosted LLM, no live MCP gateway,
        # no signing authority. The response labels this explicitly.
        exporters: list[object] = request.app.state.trace_exporters
        exporter = LocalExporter(
            capacity=256,
            sink=CompositeExporter(exporters) if exporters else None,
        )
        settings: Settings = request.app.state.settings
        store = request.app.state.investigation_store
        fingerprint = request_fingerprint(auth.tenant_id, body)
        cached = store.get(auth.tenant_id, body.incident_id, fingerprint)
        if cached is not None:
            replayed: dict[str, object] = cached["result"]
            return {**replayed, "replayed": True}
        service_evidence = None
        server = build_service_mcp(settings)
        if server is not None and not body.services:
            try:
                service_evidence = await fetch_service_evidence(
                    server,
                    host_id="host-1",
                    timeout_seconds=settings.service_mcp_timeout_seconds,
                )
            except Exception:  # noqa: BLE001 - evidence is optional, not a dependency
                logger.warning(
                    "live service evidence unavailable",
                    extra={"event": "service_evidence_unavailable"},
                )
                service_evidence = None
        # Continue the caller's trace when a valid W3C traceparent is present.
        # Invalid or absent context starts a new local trace (never fails the
        # request, because trace propagation is diagnostic, not authorization).
        root = TraceContext.parse(request.headers.get("traceparent"))
        result = run_investigation(
            auth,
            body,
            tracer=WorkflowTracer(exporter, root),
            service_evidence=service_evidence,
        )
        store.put(auth.tenant_id, body.incident_id, fingerprint, result)
        # Network export is blocking and failure-isolated; keep it off the loop.
        await asyncio.to_thread(exporter.export_jsonl)
        result["service_evidence"] = "live" if service_evidence is not None else "fixture_or_none"
        summarize = getattr(service_evidence, "summary", None)
        if callable(summarize):
            result["service_evidence_summary"] = summarize()
        result["telemetry"] = {
            "exporters": len(exporters),
            "spans": len(exporter.spans),
            "dropped": exporter.dropped,
        }
        return result

    @app.get("/v1/operations/investigations", tags=["operations"])
    async def list_investigations(
        request: Request,
        auth: Annotated[AuthContext, Depends(get_auth_context)],
        limit: int = Query(default=20, ge=1, le=100),
        offset: int = Query(default=0, ge=0, le=10_000),
    ) -> dict[str, object]:
        store = request.app.state.investigation_store
        return {
            "investigations": store.list(auth.tenant_id, limit, offset),
            "limit": limit,
            "offset": offset,
        }

    @app.get("/v1/operations/investigations/{incident_id}", tags=["operations"])
    async def get_investigation(
        incident_id: str,
        request: Request,
        auth: Annotated[AuthContext, Depends(get_auth_context)],
    ) -> dict[str, object]:
        stored = request.app.state.investigation_store.get_by_incident(
            auth.tenant_id, incident_id
        )
        if stored is None:
            raise _http_error(
                status.HTTP_404_NOT_FOUND,
                "investigation_not_found",
                "No investigation is stored for this incident.",
                _request_id(request),
            )
        record: dict[str, object] = stored
        return record

    @app.post(
        "/v1/incidents/analyze",
        tags=["analysis"],
        responses={
            200: {
                "content": {"text/event-stream": {}},
                "description": "Application-owned SSE events: meta, token, usage, done/error",
            }
        },
    )
    async def analyze_incident(
        request: Request,
        body: IncidentAnalysisRequest,
        auth: Annotated[AuthContext, Depends(get_auth_context)],
    ) -> StreamingResponse:
        request_id = _request_id(request)
        service: AnalysisService | None = request.app.state.service
        if service is None:
            raise _http_error(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "service_not_started",
                "The analysis service is not started.",
                request_id,
            )

        max_output = body.max_output_tokens or settings.max_output_tokens
        if max_output > settings.max_output_tokens:
            raise _http_error(
                status.HTTP_422_UNPROCESSABLE_CONTENT,
                "output_token_limit",
                f"max_output_tokens must not exceed {settings.max_output_tokens}.",
                request_id,
            )

        try:
            async with asyncio.timeout(settings.request_timeout_seconds):
                prepared = await service.prepare(body, auth, request_id)
        except TimeoutError as exc:
            request.app.state.metrics.request("timeout")
            raise _http_error(
                status.HTTP_504_GATEWAY_TIMEOUT,
                "request_timeout",
                "The analysis request exceeded its deadline before streaming.",
                request_id,
            ) from exc
        except QuotaExceeded as exc:
            request.app.state.metrics.request("quota_exceeded")
            raise _http_error(
                status.HTTP_429_TOO_MANY_REQUESTS,
                "quota_exceeded",
                "The tenant token quota is insufficient.",
                request_id,
            ) from exc
        except ProviderBusy as exc:
            request.app.state.metrics.request("provider_busy")
            raise _http_error(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "provider_busy",
                "The provider concurrency queue is full; retry later.",
                request_id,
            ) from exc
        except (RetrievalUnavailable, EmbeddingSchemaMismatch, EmbeddingError) as exc:
            request.app.state.metrics.request("retrieval_unavailable")
            logger.warning(
                "analysis retrieval unavailable",
                extra={
                    "event": "analysis_retrieval_unavailable",
                    "request_id": request_id,
                    "error_category": getattr(exc, "category", "retrieval_unavailable"),
                },
            )
            raise _http_error(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "retrieval_unavailable",
                "Retrieval is unavailable or its embedding schema does not match.",
                request_id,
            ) from exc
        except ProviderError as exc:
            request.app.state.metrics.request("provider_error")
            logger.warning(
                "analysis provider unavailable before streaming",
                extra={
                    "event": "analysis_provider_preheader_error",
                    "request_id": request_id,
                    "provider_error_category": exc.category,
                },
            )
            raise _http_error(
                status.HTTP_502_BAD_GATEWAY,
                "provider_error",
                "The model provider failed before the stream started.",
                request_id,
            ) from exc
        except HTTPException:
            raise
        except Exception as exc:  # noqa: BLE001
            request.app.state.metrics.request("internal_error")
            logger.exception(
                "analysis preparation failed",
                extra={
                    "event": "analysis_prepare_internal_error",
                    "request_id": request_id,
                    "error_type": type(exc).__name__,
                },
            )
            raise _http_error(
                status.HTTP_500_INTERNAL_SERVER_ERROR,
                "internal_error",
                "The analysis request failed safely.",
                request_id,
            ) from exc

        return StreamingResponse(
            service.stream(prepared, is_disconnected=request.is_disconnected),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    return app


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    service: AnalysisService | None = app.state.service
    if service is None:
        embedding = build_embedding_provider(settings)
        qdrant = AsyncQdrantClient(
            url=settings.qdrant_url,
            api_key=settings.qdrant_api_key.get_secret_value() if settings.qdrant_api_key else None,
            timeout=int(settings.qdrant_timeout_seconds),
        )
        provider = build_provider(settings)
        quota = build_quota_manager(settings)
        app.state.quota = quota
        retriever = RunbookRetriever(qdrant, embedding, settings)
        service = AnalysisService(
            settings,
            retriever,
            provider,
            quota,
            app.state.metrics,
        )
        app.state.service = service
        app.state.owned_closers.extend(
            [
                embedding.aclose,
                qdrant.close,
                provider.aclose,
                quota.close,
            ]
        )

    quota_manager: QuotaManager | None = app.state.quota
    if quota_manager is not None:
        await quota_manager.start()

    logger.info(
        "ai analyst starting",
        extra={"event": "startup", **settings.redacted_summary()},
    )
    try:
        yield
    finally:
        for closer in reversed(app.state.owned_closers):
            try:
                await closer()
            except Exception:  # noqa: BLE001 - shutdown is best effort
                logger.exception("resource close failed", extra={"event": "shutdown_error"})
        for exporter in app.state.trace_exporters:
            try:
                exporter.close()
            except Exception:  # noqa: BLE001 - shutdown is best effort
                logger.warning("trace exporter close failed")
        logger.info("ai analyst stopped", extra={"event": "shutdown"})
