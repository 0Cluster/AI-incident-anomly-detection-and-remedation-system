"""Restricted read-only diagnostic adapters for the Platform MCP server.

Only three operations are exposed: a Kafka consumer-lag snapshot, a fixed
MySQL lock-metadata query, and an allowlisted recent-error query. There is no
arbitrary SQL, shell, HTTP, or mutation path. The default fixture backend is
deterministic and requires no running platform service.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, Protocol

from ai_analyst.platform_mcp.contracts import (
    ERROR_SOURCES,
    ErrorEvent,
    ErrorSource,
    KafkaLagSnapshot,
    KafkaPartitionLag,
    MySQLLockObservation,
    MySQLLockResult,
    RecentErrorEventsResult,
    SourceMetadata,
)
from ai_analyst.platform_mcp.redaction import redact_data, redact_text
from ai_analyst.platform_mcp.settings import PlatformMCPSettings
from ai_analyst.telemetry import tenant_hash

logger = logging.getLogger(__name__)

MYSQL_LOCK_SQL = """
SELECT
    trx_id,
    trx_state,
    trx_started,
    trx_wait_started,
    trx_rows_locked,
    trx_rows_modified,
    TIMESTAMPDIFF(MICROSECOND, trx_started, UTC_TIMESTAMP(6)) / 1000000.0
        AS age_seconds,
    CASE
        WHEN trx_wait_started IS NULL THEN NULL
        ELSE TIMESTAMPDIFF(MICROSECOND, trx_wait_started, UTC_TIMESTAMP(6)) / 1000000.0
    END AS wait_seconds
FROM information_schema.innodb_trx
WHERE trx_rows_locked > 0 OR trx_wait_started IS NOT NULL
ORDER BY trx_started ASC
LIMIT %s
""".strip()

MYSQL_ERROR_EVENTS_SQL = """
SELECT event_id, event_type, event_timestamp
FROM events
WHERE source = %s
  AND (
      LOWER(event_type) LIKE %s
      OR LOWER(event_type) LIKE %s
      OR LOWER(event_type) LIKE %s
      OR LOWER(event_type) LIKE %s
  )
ORDER BY event_timestamp DESC
LIMIT %s
""".strip()


class DiagnosticError(Exception):
    category = "diagnostic_error"


class DiagnosticUnavailable(DiagnosticError):
    category = "dependency_unavailable"


class DiagnosticAuthorizationError(DiagnosticError):
    category = "not_authorized"


class Diagnostics(Protocol):
    async def kafka_consumer_lag(
        self, consumer_group: str, *, allowed_groups: Sequence[str]
    ) -> KafkaLagSnapshot: ...

    async def mysql_locks(self) -> MySQLLockResult: ...

    async def recent_error_events(
        self,
        source: ErrorSource,
        limit: int,
        *,
        allowed_sources: Sequence[str],
    ) -> RecentErrorEventsResult: ...

    async def aclose(self) -> None: ...


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _parse_datetime(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("fixture timestamps must be ISO-8601 strings")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return _utc(parsed) or datetime.now(UTC)


def _fixture_list(payload: Mapping[str, Any], key: str) -> list[Any]:
    value = payload.get(key)
    if not isinstance(value, list):
        raise ValueError(f"fixture field {key!r} must be a list")
    return value


class FixtureDiagnostics:
    """Deterministic offline adapter backed by a small local JSON fixture."""

    def __init__(self, settings: PlatformMCPSettings) -> None:
        self._settings = settings
        payload = json.loads(settings.fixture_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("diagnostic fixture must be a JSON object")
        self._payload: dict[str, Any] = payload

    async def kafka_consumer_lag(
        self, consumer_group: str, *, allowed_groups: Sequence[str]
    ) -> KafkaLagSnapshot:
        if consumer_group not in allowed_groups:
            raise DiagnosticAuthorizationError("consumer group is not in the configured allowlist")
        groups = self._payload.get("kafka")
        if not isinstance(groups, dict):
            raise DiagnosticUnavailable("fixture has no Kafka data")
        group = groups.get(consumer_group)
        if not isinstance(group, dict):
            return KafkaLagSnapshot(
                consumer_group=consumer_group,
                observed_at=datetime.now(UTC),
                state="NOT_FOUND",
                member_count=0,
                partitions=[],
                total_lag=0,
                truncated=False,
                source=SourceMetadata(backend="fixture", name="fixture.kafka"),
            )

        partitions: list[KafkaPartitionLag] = []
        raw_partitions = group.get("partitions")
        if not isinstance(raw_partitions, list):
            raise ValueError("fixture kafka partitions must be a list")
        for raw in raw_partitions:
            if not isinstance(raw, dict):
                continue
            partition = KafkaPartitionLag.model_validate(raw)
            partitions.append(partition)
        partitions.sort(key=lambda item: (item.topic, item.partition))
        truncated = len(partitions) > self._settings.max_kafka_partitions
        partitions = partitions[: self._settings.max_kafka_partitions]
        total_lag = sum(item.lag or 0 for item in partitions)
        state = group.get("state")
        member_count = group.get("member_count", 0)
        return KafkaLagSnapshot(
            consumer_group=consumer_group,
            observed_at=datetime.now(UTC),
            state=redact_text(state if isinstance(state, str) and state else "UNKNOWN")[:64],
            member_count=member_count if isinstance(member_count, int) and member_count >= 0 else 0,
            partitions=partitions,
            total_lag=total_lag,
            truncated=truncated,
            source=SourceMetadata(backend="fixture", name="fixture.kafka"),
        )

    async def mysql_locks(self) -> MySQLLockResult:
        raw_locks = _fixture_list(self._payload, "mysql_locks")
        locks: list[MySQLLockObservation] = []
        for raw in raw_locks:
            if not isinstance(raw, dict):
                continue
            item = dict(raw)
            item["transaction_id"] = redact_text(str(item.get("transaction_id", "unknown")))
            item["state"] = redact_text(str(item.get("state", "UNKNOWN")))
            locks.append(MySQLLockObservation.model_validate(item))
        locks.sort(key=lambda item: (item.started_at, item.transaction_id))
        truncated = len(locks) > self._settings.max_lock_rows
        locks = locks[: self._settings.max_lock_rows]
        return MySQLLockResult(
            observed_at=datetime.now(UTC),
            locks=locks,
            truncated=truncated,
            source=SourceMetadata(backend="fixture", name="fixture.mysql"),
        )

    async def recent_error_events(
        self,
        source: ErrorSource,
        limit: int,
        *,
        allowed_sources: Sequence[str],
    ) -> RecentErrorEventsResult:
        if source not in allowed_sources:
            raise DiagnosticAuthorizationError(
                "error-event source is not in the configured allowlist"
            )
        bounded_limit = max(1, min(limit, self._settings.max_error_rows))
        raw_groups = self._payload.get("error_events")
        if not isinstance(raw_groups, dict):
            raw_events: list[Any] = []
        else:
            candidate = raw_groups.get(source, [])
            raw_events = candidate if isinstance(candidate, list) else []

        events: list[ErrorEvent] = []
        for raw in raw_events:
            if not isinstance(raw, dict):
                continue
            item = dict(raw)
            item["event_id"] = redact_text(str(item.get("event_id", "unknown")))
            item["event_type"] = redact_text(str(item.get("event_type", "unknown")))
            item["event_timestamp"] = _parse_datetime(item.get("event_timestamp"))
            item["observed_at"] = datetime.now(UTC)
            item["source"] = SourceMetadata(backend="fixture", name="fixture.events")
            events.append(ErrorEvent.model_validate(item))
        events.sort(key=lambda item: item.event_timestamp, reverse=True)
        truncated = len(events) > bounded_limit
        events = events[:bounded_limit]
        return RecentErrorEventsResult(
            requested_source=source,
            observed_at=datetime.now(UTC),
            events=events,
            truncated=truncated,
            source=SourceMetadata(backend="fixture", name="fixture.events"),
        )

    async def aclose(self) -> None:
        return None


class LiveDiagnostics:
    """Kafka Admin + read-only MySQL metadata adapter.

    The optional ``platform`` extra installs ``confluent-kafka`` and
    ``PyMySQL``. Imports are lazy so the default fixture/test path never needs a
    broker, database, or native library.
    """

    def __init__(self, settings: PlatformMCPSettings) -> None:
        self._settings = settings

    async def kafka_consumer_lag(
        self, consumer_group: str, *, allowed_groups: Sequence[str]
    ) -> KafkaLagSnapshot:
        if consumer_group not in allowed_groups:
            raise DiagnosticAuthorizationError("consumer group is not in the configured allowlist")
        try:
            return await asyncio.to_thread(self._kafka_consumer_lag_sync, consumer_group)
        except DiagnosticError:
            raise
        except Exception as exc:  # noqa: BLE001 - adapter boundary
            logger.warning(
                "kafka diagnostic failed",
                extra={
                    "event": "kafka_diagnostic_failed",
                    "tenant_hash": tenant_hash(self._settings.scope_tenant),
                    "consumer_group": consumer_group,
                    "error_type": type(exc).__name__,
                },
            )
            raise DiagnosticUnavailable("Kafka admin diagnostics are unavailable") from exc

    def _kafka_consumer_lag_sync(self, consumer_group: str) -> KafkaLagSnapshot:
        try:
            from confluent_kafka import (  # type: ignore[import-untyped]
                ConsumerGroupTopicPartitions,
                TopicPartition,
            )
            from confluent_kafka.admin import (  # type: ignore[import-untyped]
                AdminClient,
                OffsetSpec,
            )
        except ImportError as exc:  # pragma: no cover - requires optional extra
            raise DiagnosticUnavailable(
                "install the ai-analyst platform extra for live Kafka diagnostics"
            ) from exc

        timeout = self._settings.kafka_timeout_seconds
        admin = AdminClient(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                "client.id": self._settings.kafka_client_id,
                "socket.timeout.ms": int(timeout * 1000),
                "request.timeout.ms": int(timeout * 1000),
            }
        )
        group_future = admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(consumer_group)]
        )[consumer_group]
        group_result = group_future.result(timeout=timeout)
        topic_partitions = list(group_result.topic_partitions or [])

        state = "UNKNOWN"
        member_count = 0
        try:
            description = admin.describe_consumer_groups([consumer_group])[consumer_group].result(
                timeout=timeout
            )
            state_value = getattr(getattr(description, "state", None), "name", None)
            if isinstance(state_value, str):
                state = state_value
            members = getattr(description, "members", None)
            if isinstance(members, list):
                member_count = len(members)
        except Exception:  # noqa: BLE001 - group state is optional metadata
            logger.info(
                "consumer group description unavailable",
                extra={
                    "event": "kafka_group_description_unavailable",
                    "consumer_group": consumer_group,
                },
            )

        latest_requests: dict[Any, Any] = {
            TopicPartition(tp.topic, tp.partition): OffsetSpec.latest() for tp in topic_partitions
        }
        latest_futures = (
            admin.list_offsets(latest_requests, request_timeout=timeout) if latest_requests else {}
        )
        partitions: list[KafkaPartitionLag] = []
        for tp in topic_partitions:
            committed_raw = int(getattr(tp, "offset", -1))
            committed = committed_raw if committed_raw >= 0 else None
            latest: int | None = None
            future = latest_futures.get(TopicPartition(tp.topic, tp.partition))
            if future is not None:
                try:
                    latest_raw = int(future.result(timeout=timeout).offset)
                    latest = latest_raw if latest_raw >= 0 else None
                except Exception:  # noqa: BLE001 - one partition can be unavailable
                    latest = None
            lag = (
                max(0, latest - committed) if latest is not None and committed is not None else None
            )
            partitions.append(
                KafkaPartitionLag(
                    topic=str(tp.topic),
                    partition=int(tp.partition),
                    committed_offset=committed,
                    latest_offset=latest,
                    lag=lag,
                )
            )

        partitions.sort(key=lambda item: (item.topic, item.partition))
        truncated = len(partitions) > self._settings.max_kafka_partitions
        partitions = partitions[: self._settings.max_kafka_partitions]
        return KafkaLagSnapshot(
            consumer_group=consumer_group,
            observed_at=datetime.now(UTC),
            state=redact_text(state)[:64] or "UNKNOWN",
            member_count=member_count,
            partitions=partitions,
            total_lag=sum(item.lag or 0 for item in partitions),
            truncated=truncated,
            source=SourceMetadata(backend="kafka", name="kafka.admin"),
        )

    async def mysql_locks(self) -> MySQLLockResult:
        try:
            return await asyncio.to_thread(self._mysql_locks_sync)
        except DiagnosticError:
            raise
        except Exception as exc:  # noqa: BLE001 - adapter boundary
            logger.warning(
                "mysql lock diagnostic failed",
                extra={
                    "event": "mysql_lock_diagnostic_failed",
                    "tenant_hash": tenant_hash(self._settings.scope_tenant),
                    "error_type": type(exc).__name__,
                },
            )
            raise DiagnosticUnavailable("MySQL lock diagnostics are unavailable") from exc

    def _mysql_locks_sync(self) -> MySQLLockResult:
        connection = self._connect_mysql()
        try:
            with connection.cursor() as cursor:
                cursor.execute("SET SESSION TRANSACTION READ ONLY")
                cursor.execute("START TRANSACTION READ ONLY")
                cursor.execute(MYSQL_LOCK_SQL, (self._settings.max_lock_rows,))
                rows = cursor.fetchall()
            connection.rollback()
        finally:
            connection.close()

        locks: list[MySQLLockObservation] = []
        for row in rows:
            started_at = _utc(row.get("trx_started"))
            if started_at is None:
                continue
            wait_started_at = _utc(row.get("trx_wait_started"))
            locks.append(
                MySQLLockObservation(
                    transaction_id=redact_text(str(row.get("trx_id", "unknown")))[:64],
                    state=redact_text(str(row.get("trx_state", "UNKNOWN")))[:32],
                    started_at=started_at,
                    wait_started_at=wait_started_at,
                    age_seconds=max(0.0, float(row.get("age_seconds") or 0.0)),
                    wait_seconds=(
                        max(0.0, float(row["wait_seconds"]))
                        if row.get("wait_seconds") is not None
                        else None
                    ),
                    rows_locked=max(0, int(row.get("trx_rows_locked") or 0)),
                    rows_modified=max(0, int(row.get("trx_rows_modified") or 0)),
                )
            )
        locks.sort(key=lambda item: (item.started_at, item.transaction_id))
        truncated = len(locks) > self._settings.max_lock_rows
        return MySQLLockResult(
            observed_at=datetime.now(UTC),
            locks=locks[: self._settings.max_lock_rows],
            truncated=truncated,
            source=SourceMetadata(backend="mysql", name="mysql.innodb_trx"),
        )

    async def recent_error_events(
        self,
        source: ErrorSource,
        limit: int,
        *,
        allowed_sources: Sequence[str],
    ) -> RecentErrorEventsResult:
        if source not in allowed_sources:
            raise DiagnosticAuthorizationError(
                "error-event source is not in the configured allowlist"
            )
        try:
            return await asyncio.to_thread(self._recent_error_events_sync, source, limit)
        except DiagnosticError:
            raise
        except Exception as exc:  # noqa: BLE001 - adapter boundary
            logger.warning(
                "mysql error-event diagnostic failed",
                extra={
                    "event": "mysql_error_events_diagnostic_failed",
                    "tenant_hash": tenant_hash(self._settings.scope_tenant),
                    "source": source,
                    "error_type": type(exc).__name__,
                },
            )
            raise DiagnosticUnavailable("MySQL error-event diagnostics are unavailable") from exc

    def _recent_error_events_sync(self, source: ErrorSource, limit: int) -> RecentErrorEventsResult:
        bounded_limit = max(1, min(limit, self._settings.max_error_rows))
        connection = self._connect_mysql()
        try:
            with connection.cursor() as cursor:
                cursor.execute("SET SESSION TRANSACTION READ ONLY")
                cursor.execute("START TRANSACTION READ ONLY")
                cursor.execute(
                    MYSQL_ERROR_EVENTS_SQL,
                    (source, "%fail%", "%error%", "%timeout%", "%deadletter%", bounded_limit),
                )
                rows = cursor.fetchall()
            connection.rollback()
        finally:
            connection.close()

        observed_at = datetime.now(UTC)
        events: list[ErrorEvent] = []
        for row in rows:
            event_timestamp = _utc(row.get("event_timestamp"))
            if event_timestamp is None:
                continue
            events.append(
                ErrorEvent(
                    event_id=redact_text(str(row.get("event_id", "unknown")))[:128],
                    event_type=redact_text(str(row.get("event_type", "unknown")))[:128],
                    event_timestamp=event_timestamp,
                    observed_at=observed_at,
                    source=SourceMetadata(backend="mysql", name="mysql.events"),
                )
            )
        events.sort(key=lambda item: item.event_timestamp, reverse=True)
        return RecentErrorEventsResult(
            requested_source=source,
            observed_at=observed_at,
            events=events,
            truncated=len(rows) >= bounded_limit,
            source=SourceMetadata(backend="mysql", name="mysql.events"),
        )

    def _connect_mysql(self) -> Any:
        try:
            import pymysql  # type: ignore[import-untyped]
            from pymysql.cursors import DictCursor  # type: ignore[import-untyped]
        except ImportError as exc:  # pragma: no cover - requires optional extra
            raise DiagnosticUnavailable(
                "install the ai-analyst platform extra for live MySQL diagnostics"
            ) from exc
        if self._settings.mysql_user is None or self._settings.mysql_password is None:
            raise DiagnosticUnavailable("MySQL diagnostics credentials are not configured")
        return pymysql.connect(
            host=self._settings.mysql_host,
            port=self._settings.mysql_port,
            user=self._settings.mysql_user,
            password=self._settings.mysql_password.get_secret_value(),
            database=self._settings.mysql_database,
            connect_timeout=int(self._settings.mysql_timeout_seconds),
            read_timeout=int(self._settings.mysql_timeout_seconds),
            write_timeout=int(self._settings.mysql_timeout_seconds),
            autocommit=False,
            cursorclass=DictCursor,
            charset="utf8mb4",
        )

    async def aclose(self) -> None:
        return None


class ScopedDiagnostics:
    """Enforce server-side resource allowlists independent of model output."""

    def __init__(
        self,
        diagnostics: Diagnostics,
        settings: PlatformMCPSettings,
    ) -> None:
        self._diagnostics = diagnostics
        self._groups = frozenset(settings.consumer_groups)
        self._sources = frozenset(settings.error_sources).intersection(ERROR_SOURCES)

    async def kafka_consumer_lag(self, consumer_group: str) -> KafkaLagSnapshot:
        result = await self._diagnostics.kafka_consumer_lag(
            consumer_group, allowed_groups=tuple(self._groups)
        )
        return KafkaLagSnapshot.model_validate(redact_data(result.model_dump(mode="json")))

    async def mysql_locks(self) -> MySQLLockResult:
        result = await self._diagnostics.mysql_locks()
        return MySQLLockResult.model_validate(redact_data(result.model_dump(mode="json")))

    async def recent_error_events(self, source: ErrorSource, limit: int) -> RecentErrorEventsResult:
        result = await self._diagnostics.recent_error_events(
            source, limit, allowed_sources=tuple(self._sources)
        )
        return RecentErrorEventsResult.model_validate(redact_data(result.model_dump(mode="json")))

    async def aclose(self) -> None:
        await self._diagnostics.aclose()


def build_diagnostics(settings: PlatformMCPSettings) -> Diagnostics:
    if settings.backend == "fixture":
        return FixtureDiagnostics(settings)
    if settings.backend == "live":
        return LiveDiagnostics(settings)
    raise ValueError(f"unsupported diagnostic backend: {settings.backend}")
