from __future__ import annotations

import asyncio
import os
import sys

import pytest
from mcp import StdioServerParameters

from ai_analyst.react.toolbox import MCPToolbox


@pytest.mark.asyncio
@pytest.mark.mcp_transport
async def test_bounded_stdio_transport_discovery_and_call() -> None:
    env = dict(os.environ)
    env.update(
        {
            "PLATFORM_MCP_BACKEND": "fixture",
            "PLATFORM_MCP_LOG_LEVEL": "ERROR",
            "PLATFORM_MCP_SCOPE_TENANT": "tenant-alpha",
        }
    )
    toolbox = MCPToolbox(
        StdioServerParameters(
            command=sys.executable,
            args=["-m", "ai_analyst.platform_mcp", "--transport", "stdio"],
            env=env,
        ),
        read_timeout_seconds=5.0,
    )
    async with toolbox:
        tools = await asyncio.wait_for(toolbox.list_tools(), timeout=8.0)
        assert {tool.name for tool in tools} == {
            "get_kafka_consumer_lag",
            "inspect_mysql_locks",
            "get_recent_error_events",
        }
        outcome = await asyncio.wait_for(
            toolbox.call_tool(
                "get_kafka_consumer_lag",
                {"consumer_group": "ingestion-service-consumer"},
                timeout_seconds=4.0,
            ),
            timeout=8.0,
        )
    assert not outcome.is_error
    assert isinstance(outcome.structured, dict)
    assert outcome.structured["source"]["backend"] == "fixture"
