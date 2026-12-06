"""Tiny stdio MCP server that returns a fixture service inventory.

Run with ``python -m tests.fixtures.service_mcp`` from the project root.
Used only by the offline Python bridge tests.
"""

from __future__ import annotations

import asyncio

from mcp.server import MCPServer

SERVICES = [
    {
        "service_id": "unit:worker",
        "tenant_id": "tenant-alpha",
        "host_id": "host-1",
        "agent_id": "agent-1",
        "observed_at_unix_ms": 1_700_000_000_000,
        "truncated": False,
        "instance_count": 2,
        "total_rss_kib": 4096,
        "total_fds": 14,
        "instances": [
            {"instance_id": "inst-1", "pid": 10, "state": "running"},
            {"instance_id": "inst-2", "pid": 11, "state": "running"},
        ],
        "health": [
            {"check_id": "tcp", "status": "up", "consecutive_failures": 0},
        ],
    },
    {
        "service_id": "unit:broken",
        "tenant_id": "tenant-alpha",
        "host_id": "host-1",
        "agent_id": "agent-1",
        "observed_at_unix_ms": 1_700_000_000_000,
        "truncated": False,
        "instance_count": 0,
        "total_rss_kib": 0,
        "total_fds": 0,
        "instances": [],
        "health": [
            {"check_id": "http", "status": "down", "consecutive_failures": 3},
        ],
    },
]


def build() -> MCPServer:
    server: MCPServer = MCPServer(
        name="service-evidence-fixture",
        version="0.1.0",
        instructions="Fixture service inventory for offline tests.",
    )

    @server.tool(
        name="services.list",
        description="List bounded service inventory for the tenant.",
    )
    async def services_list() -> dict[str, object]:
        return {"services": SERVICES}

    @server.tool(
        name="services.get",
        description="Read one service.",
    )
    async def services_get(service_id: str) -> dict[str, object]:
        for service in SERVICES:
            if service["service_id"] == service_id:
                return service
        raise ValueError("unknown service")

    @server.tool(
        name="hosts.list",
        description="List hosts.",
    )
    async def hosts_list() -> dict[str, object]:
        return {"hosts": [{"host_id": "host-1", "agents": [{"agent_id": "agent-1"}]}]}

    return server


def main() -> None:
    asyncio.run(build().run_stdio_async())


if __name__ == "__main__":
    main()
