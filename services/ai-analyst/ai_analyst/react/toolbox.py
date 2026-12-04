"""MCP client adapter used by the ReAct runtime."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Protocol

from mcp import Client, StdioServerParameters
from mcp.server import MCPServer

from ai_analyst.react.models import ToolSpec

logger = logging.getLogger(__name__)


class ToolboxError(Exception):
    """A tool-discovery or transport failure before a tool can be dispatched."""


@dataclass(frozen=True, slots=True)
class ToolCallOutcome:
    is_error: bool
    structured: Any | None
    text: str


class Toolbox(Protocol):
    async def list_tools(self) -> tuple[ToolSpec, ...]: ...

    async def call_tool(
        self, name: str, arguments: dict[str, Any], *, timeout_seconds: float
    ) -> ToolCallOutcome: ...


def _normalize_structured(value: Any) -> Any:
    # MCP SDK wraps a top-level list output in {"result": [...]}. Preserve
    # dictionaries that merely happen to contain a "result" key alongside data.
    if isinstance(value, dict) and set(value) == {"result"} and isinstance(value["result"], list):
        return value["result"]
    return value


def _text_content(result: Any) -> str:
    parts: list[str] = []
    content = getattr(result, "content", None)
    if isinstance(content, list):
        for item in content:
            text = getattr(item, "text", None)
            if isinstance(text, str):
                parts.append(text)
    return "\n".join(parts)


def parse_text_payload(text: str) -> Any | None:
    stripped = text.strip()
    if not stripped or len(stripped) > 64_000:
        return None
    try:
        return json.loads(stripped)
    except json.JSONDecodeError:
        return None


class MCPToolbox:
    """Own one MCP client session for the duration of an investigation."""

    def __init__(
        self,
        server: MCPServer | StdioServerParameters | str,
        *,
        read_timeout_seconds: float = 4.0,
    ) -> None:
        self._server = server
        self._read_timeout_seconds = read_timeout_seconds
        self._client: Client | None = None

    async def __aenter__(self) -> MCPToolbox:
        self._client = Client(
            self._server,
            read_timeout_seconds=self._read_timeout_seconds,
            cache=None,
        )
        await self._client.__aenter__()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.__aexit__(exc_type, exc, traceback)

    def _require_client(self) -> Client:
        if self._client is None:
            raise ToolboxError("MCP client is not connected")
        return self._client

    async def list_tools(self) -> tuple[ToolSpec, ...]:
        client = self._require_client()
        try:
            listing = await client.list_tools()
        except Exception as exc:  # noqa: BLE001 - transport boundary
            raise ToolboxError("MCP tool discovery failed") from exc
        if listing.next_cursor is not None:
            raise ToolboxError("MCP tool listing exceeded the one-page discovery bound")
        tools: list[ToolSpec] = []
        for tool in listing.tools:
            schema = getattr(tool, "input_schema", None)
            if not isinstance(schema, dict):
                raise ToolboxError(f"tool {tool.name!r} has no object input schema")
            tools.append(
                ToolSpec(
                    name=tool.name,
                    description=(tool.description or "No description provided.")[:2000],
                    input_schema=schema,
                )
            )
        return tuple(tools)

    async def call_tool(
        self, name: str, arguments: dict[str, Any], *, timeout_seconds: float
    ) -> ToolCallOutcome:
        client = self._require_client()
        bounded_timeout = max(0.05, min(timeout_seconds, self._read_timeout_seconds))
        result = await client.call_tool(
            name,
            arguments,
            read_timeout_seconds=bounded_timeout,
        )
        structured = _normalize_structured(getattr(result, "structured_content", None))
        text = _text_content(result)
        if structured is None:
            structured = parse_text_payload(text)
        return ToolCallOutcome(
            is_error=bool(getattr(result, "is_error", False)),
            structured=structured,
            text=text,
        )
