"""Standalone, read-only platform diagnostic MCP server.

The MCP layer is a protocol boundary. It discovers and validates tool shapes;
the AI Analyst runtime owns planning, budgets, and user authorization. This
package never exposes arbitrary shell, SQL, or mutation tools.
"""

from ai_analyst.platform_mcp.server import build_platform_server

__all__ = ["build_platform_server"]
