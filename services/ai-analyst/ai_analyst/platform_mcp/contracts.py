"""Bounded, structured contracts for Platform MCP tool responses."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

ErrorSource = Literal["checkout-api", "payment-api", "ingestion-service"]
ERROR_SOURCES: tuple[ErrorSource, ...] = (
    "checkout-api",
    "payment-api",
    "ingestion-service",
)


class _Contract(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceMetadata(_Contract):
    """Provenance for one observation. It never contains credentials."""

    backend: Literal["fixture", "kafka", "mysql"]
    name: str = Field(min_length=1, max_length=128)
    read_only: bool = True


class KafkaPartitionLag(_Contract):
    topic: str = Field(min_length=1, max_length=249)
    partition: int = Field(ge=0)
    committed_offset: int | None = None
    latest_offset: int | None = None
    lag: int | None = Field(default=None, ge=0)


class KafkaLagSnapshot(_Contract):
    consumer_group: str = Field(min_length=1, max_length=128)
    observed_at: datetime
    state: str = Field(min_length=1, max_length=64)
    member_count: int = Field(ge=0)
    partitions: list[KafkaPartitionLag]
    total_lag: int = Field(ge=0)
    truncated: bool
    source: SourceMetadata


class MySQLLockObservation(_Contract):
    """Lock-related transaction metadata without SQL text or parameters."""

    transaction_id: str = Field(min_length=1, max_length=64)
    state: str = Field(min_length=1, max_length=32)
    started_at: datetime
    wait_started_at: datetime | None = None
    age_seconds: float = Field(ge=0)
    wait_seconds: float | None = Field(default=None, ge=0)
    rows_locked: int = Field(ge=0)
    rows_modified: int = Field(ge=0)


class MySQLLockResult(_Contract):
    observed_at: datetime
    locks: list[MySQLLockObservation]
    truncated: bool
    source: SourceMetadata


class ErrorEvent(_Contract):
    event_id: str = Field(min_length=1, max_length=128)
    event_type: str = Field(min_length=1, max_length=128)
    event_timestamp: datetime
    observed_at: datetime
    source: SourceMetadata


class RecentErrorEventsResult(_Contract):
    requested_source: ErrorSource
    observed_at: datetime
    events: list[ErrorEvent]
    truncated: bool
    source: SourceMetadata
