"""CLI: run one bounded incident investigation through MCP diagnostics."""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
from collections.abc import Sequence

from mcp import StdioServerParameters
from qdrant_client import AsyncQdrantClient

from ai_analyst.config import Settings
from ai_analyst.embeddings import build_embedding_provider
from ai_analyst.models import AuthContext, IncidentAnalysisRequest
from ai_analyst.platform_mcp.server import build_platform_server
from ai_analyst.platform_mcp.settings import PlatformMCPSettings
from ai_analyst.providers import build_provider
from ai_analyst.providers.base import LLMProvider
from ai_analyst.react.planner import MockReActPlanner, ProviderReActPlanner, ReActPlanner
from ai_analyst.react.runtime import ReActRuntime
from ai_analyst.react.service import IncidentInvestigator
from ai_analyst.react.settings import ReActSettings
from ai_analyst.react.toolbox import MCPToolbox
from ai_analyst.retrieval import RunbookRetriever
from ai_analyst.telemetry import configure_logging

_TENANT_PATTERN = re.compile(r"^[A-Za-z0-9._:-]+$")


async def _run(
    *,
    incident: IncidentAnalysisRequest,
    tenant: str,
    planner_name: str,
    transport: str,
) -> str:
    settings = Settings()
    react_settings = ReActSettings()
    configure_logging(settings.log_level)

    embedding = build_embedding_provider(settings)
    qdrant = AsyncQdrantClient(
        url=settings.qdrant_url,
        api_key=settings.qdrant_api_key.get_secret_value() if settings.qdrant_api_key else None,
        timeout=int(settings.qdrant_timeout_seconds),
    )
    provider: LLMProvider | None = None
    try:
        retriever = RunbookRetriever(qdrant, embedding, settings)
        planner: ReActPlanner
        if planner_name == "provider":
            provider = build_provider(settings)
            planner = ProviderReActPlanner(
                provider,
                max_prompt_chars=react_settings.max_prompt_chars,
                max_output_tokens=react_settings.planner_max_output_tokens,
                temperature=react_settings.planner_temperature,
                max_output_chars=react_settings.max_observation_chars * 2,
            )
        else:
            planner = MockReActPlanner()

        server_settings = PlatformMCPSettings(scope_tenant=tenant)
        if transport == "in-process":
            server = build_platform_server(server_settings)
            toolbox = MCPToolbox(server, read_timeout_seconds=server_settings.tool_timeout_seconds)
        else:
            env = dict(os.environ)
            env["PLATFORM_MCP_SCOPE_TENANT"] = tenant
            toolbox = MCPToolbox(
                StdioServerParameters(
                    command=sys.executable,
                    args=["-m", "ai_analyst.platform_mcp", "--transport", "stdio"],
                    env=env,
                ),
                read_timeout_seconds=server_settings.tool_timeout_seconds,
            )

        async with toolbox:
            runtime = ReActRuntime(react_settings, planner, toolbox)
            investigator = IncidentInvestigator(
                settings,
                react_settings,
                retriever,
                runtime,
            )
            run = await investigator.investigate(
                incident,
                AuthContext(tenant_id=tenant, subject="local-cli"),
            )
        return run.model_dump_json(indent=2)
    finally:
        await embedding.aclose()
        await qdrant.close()
        if provider is not None:
            await provider.aclose()


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--incident-file",
        required=True,
        help="path to one IncidentAnalysisRequest JSON object (no tenant_id field)",
    )
    parser.add_argument(
        "--tenant",
        default="local-tenant",
        help=(
            "trusted local tenant scope for retrieval and diagnostics; never read from the incident"
        ),
    )
    parser.add_argument(
        "--planner",
        choices=("mock", "provider"),
        default="mock",
        help=(
            "mock is deterministic/offline; provider uses AI_ANALYST_LLM_* "
            "through the existing adapter"
        ),
    )
    parser.add_argument(
        "--transport",
        choices=("stdio", "in-process"),
        default="stdio",
        help="stdio launches the standalone MCP server as a subprocess",
    )
    args = parser.parse_args(argv)
    if not _TENANT_PATTERN.fullmatch(args.tenant or "") or len(args.tenant) > 64:
        parser.error("--tenant must match ^[A-Za-z0-9._:-]+$ and be at most 64 characters")

    with open(args.incident_file, encoding="utf-8") as handle:
        incident = IncidentAnalysisRequest.model_validate_json(handle.read())
    result = asyncio.run(
        _run(
            incident=incident,
            tenant=args.tenant,
            planner_name=args.planner,
            transport=args.transport,
        )
    )
    print(result)


if __name__ == "__main__":
    main()
