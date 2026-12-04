from __future__ import annotations

from typing import Any

import pytest
from mcp import Client

from ai_analyst.platform_mcp.diagnostics import MYSQL_ERROR_EVENTS_SQL, MYSQL_LOCK_SQL
from ai_analyst.platform_mcp.server import build_platform_server
from ai_analyst.platform_mcp.settings import PlatformMCPSettings


def settings(**overrides: Any) -> PlatformMCPSettings:
    return PlatformMCPSettings(**overrides)


async def tool_names(server: Any) -> list[str]:
    async with Client(server) as client:
        listing = await client.list_tools()
        return [tool.name for tool in listing.tools]


@pytest.mark.asyncio
async def test_mcp_discovers_exactly_three_read_only_tools() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        listing = await client.list_tools()
    names = [tool.name for tool in listing.tools]
    assert names == [
        "get_kafka_consumer_lag",
        "inspect_mysql_locks",
        "get_recent_error_events",
    ]
    assert "query_db" not in names
    for tool in listing.tools:
        assert tool.annotations is not None
        assert tool.annotations.read_only_hint is True
        assert tool.annotations.destructive_hint is False
        assert tool.input_schema["type"] == "object"


@pytest.mark.asyncio
async def test_advertised_schemas_forbid_undeclared_properties() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        listing = await client.list_tools()
    assert len(listing.tools) == 3
    for tool in listing.tools:
        assert tool.input_schema.get("additionalProperties") is False


@pytest.mark.asyncio
async def test_unexpected_arguments_are_rejected_before_dispatch() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        kafka = await client.call_tool(
            "get_kafka_consumer_lag",
            {"consumer_group": "ingestion-service-consumer", "sql": "SELECT 1"},
        )
        locks = await client.call_tool("inspect_mysql_locks", {"sql": "SELECT 1"})
        events = await client.call_tool(
            "get_recent_error_events",
            {"source": "checkout-api", "limit": 5, "sql": "SELECT 1"},
        )
    for result in (kafka, locks, events):
        assert result.is_error
        text = " ".join(getattr(item, "text", "") for item in result.content)
        assert "invalid_arguments" in text
        assert "sql" in text


@pytest.mark.asyncio
async def test_valid_kafka_lag_call_has_metadata_and_partition_bounds() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        result = await client.call_tool(
            "get_kafka_consumer_lag",
            {"consumer_group": "ingestion-service-consumer"},
        )
    assert not result.is_error
    payload = result.structured_content
    assert isinstance(payload, dict)
    assert payload["consumer_group"] == "ingestion-service-consumer"
    assert payload["observed_at"]
    assert payload["source"] == {
        "backend": "fixture",
        "name": "fixture.kafka",
        "read_only": True,
    }
    assert 0 < len(payload["partitions"]) <= 50
    assert isinstance(payload["total_lag"], int)


@pytest.mark.asyncio
async def test_invalid_kafka_group_values_are_rejected_before_adapter() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        empty = await client.call_tool("get_kafka_consumer_lag", {"consumer_group": "   "})
        too_long = await client.call_tool("get_kafka_consumer_lag", {"consumer_group": "a" * 129})
        bad_chars = await client.call_tool(
            "get_kafka_consumer_lag", {"consumer_group": "group with spaces"}
        )
        not_allowed = await client.call_tool(
            "get_kafka_consumer_lag", {"consumer_group": "not-allowlisted"}
        )
    assert empty.is_error
    assert too_long.is_error
    assert bad_chars.is_error
    assert not_allowed.is_error
    assert "not_authorized" in " ".join(getattr(item, "text", "") for item in not_allowed.content)


@pytest.mark.asyncio
async def test_mysql_lock_call_returns_bounded_metadata_without_sql_text() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        result = await client.call_tool("inspect_mysql_locks", {})
    assert not result.is_error
    payload = result.structured_content
    assert isinstance(payload, dict)
    assert payload["locks"]
    assert payload["source"]["backend"] == "fixture"
    for lock in payload["locks"]:
        assert set(lock) == {
            "transaction_id",
            "state",
            "started_at",
            "wait_started_at",
            "age_seconds",
            "wait_seconds",
            "rows_locked",
            "rows_modified",
        }
        assert "trx_query" not in lock
        assert "sql" not in lock


@pytest.mark.asyncio
async def test_recent_errors_allowlist_bounds_and_redaction() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        result = await client.call_tool(
            "get_recent_error_events", {"source": "checkout-api", "limit": 100}
        )
        bad_source = await client.call_tool(
            "get_recent_error_events", {"source": "other-service", "limit": 10}
        )
        bad_limit = await client.call_tool(
            "get_recent_error_events", {"source": "checkout-api", "limit": 101}
        )
        zero_limit = await client.call_tool(
            "get_recent_error_events", {"source": "checkout-api", "limit": 0}
        )
    assert not result.is_error
    payload = result.structured_content
    assert isinstance(payload, dict)
    assert payload["requested_source"] == "checkout-api"
    assert payload["source"]["backend"] == "fixture"
    assert payload["events"]
    serialized = str(payload)
    assert "sk-test-not-a-real-key-0001" not in serialized
    assert "[REDACTED]" in serialized
    for event in payload["events"]:
        assert set(event) == {
            "event_id",
            "event_type",
            "event_timestamp",
            "observed_at",
            "source",
        }
    assert bad_source.is_error
    assert bad_limit.is_error
    assert zero_limit.is_error


@pytest.mark.asyncio
async def test_tool_row_caps_are_enforced_server_side() -> None:
    server = build_platform_server(settings(max_error_rows=2, max_lock_rows=1))
    async with Client(server) as client:
        errors = await client.call_tool(
            "get_recent_error_events", {"source": "checkout-api", "limit": 100}
        )
        locks = await client.call_tool("inspect_mysql_locks", {})
    assert not errors.is_error
    assert not locks.is_error
    assert len(errors.structured_content["events"]) == 2  # type: ignore[index]
    assert errors.structured_content["truncated"] is True  # type: ignore[index]
    assert len(locks.structured_content["locks"]) == 1  # type: ignore[index]
    assert locks.structured_content["truncated"] is True  # type: ignore[index]


@pytest.mark.asyncio
async def test_unknown_tool_is_rejected() -> None:
    server = build_platform_server(settings())
    async with Client(server) as client:
        result = await client.call_tool("query_db", {"sql": "SELECT * FROM secrets"})
    assert result.is_error
    assert "unknown" in " ".join(getattr(item, "text", "") for item in result.content).lower()


def test_mysql_queries_are_fixed_constants_with_one_limit_parameter() -> None:
    assert MYSQL_LOCK_SQL.count("%s") == 1
    assert MYSQL_ERROR_EVENTS_SQL.count("%s") == 6
    assert "{" not in MYSQL_LOCK_SQL
    assert "{" not in MYSQL_ERROR_EVENTS_SQL
    assert "trx_query" not in MYSQL_LOCK_SQL
    assert "payload" not in MYSQL_ERROR_EVENTS_SQL.lower()


def test_http_mode_requires_a_real_bearer_token() -> None:
    with pytest.raises(ValueError):
        PlatformMCPSettings(http_auth_token="short")
    configured = PlatformMCPSettings(http_auth_token="test-token-0123456789abcdef")
    server = build_platform_server(configured)
    assert server.name == "platform-diagnostics"
