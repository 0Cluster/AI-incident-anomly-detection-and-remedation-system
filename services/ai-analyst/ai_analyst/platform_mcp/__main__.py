"""Run the standalone Platform MCP server."""

from __future__ import annotations

import argparse
import asyncio
import logging
from collections.abc import Sequence

from ai_analyst.platform_mcp.server import build_platform_server
from ai_analyst.platform_mcp.settings import PlatformMCPSettings
from ai_analyst.telemetry import configure_logging, tenant_hash

logger = logging.getLogger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--transport",
        choices=("stdio", "streamable-http"),
        default="stdio",
        help="stdio is the local/default transport; HTTP requires a configured bearer token",
    )
    args = parser.parse_args(argv)

    settings = PlatformMCPSettings()
    configure_logging(settings.log_level)
    if args.transport == "streamable-http" and settings.http_auth_token is None:
        parser.error("PLATFORM_MCP_HTTP_AUTH_TOKEN is required for streamable-http")
    if args.transport == "streamable-http" and settings.http_host not in {
        "127.0.0.1",
        "localhost",
        "::1",
    }:
        logger.warning(
            "streamable HTTP is bound to a non-loopback host",
            extra={
                "event": "mcp_http_non_loopback_bind",
                "http_host": settings.http_host,
                "tenant_hash": tenant_hash(settings.scope_tenant),
            },
        )

    server = build_platform_server(settings)
    logger.info(
        "starting platform MCP server",
        extra={
            "event": "mcp_server_starting",
            "tenant_hash": tenant_hash(settings.scope_tenant),
            "transport": args.transport,
            "config": settings.redacted_summary(),
        },
    )

    if args.transport == "stdio":
        asyncio.run(server.run_stdio_async())
        return
    asyncio.run(
        server.run_streamable_http_async(
            host=settings.http_host,
            port=settings.http_port,
            streamable_http_path=settings.http_path,
            json_response=True,
            stateless_http=True,
        )
    )


if __name__ == "__main__":
    main()
