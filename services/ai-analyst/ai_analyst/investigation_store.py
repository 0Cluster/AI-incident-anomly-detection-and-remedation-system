"""Bounded, hash-chained durable state for investigation workflows.

The store is local and caller-independent: tenants never supply a path. Each
record is a redacted result snapshot keyed by tenant, incident, and a canonical
request fingerprint, so replaying the same request is idempotent. A torn tail is
truncated on reopen; a complete but edited record fails closed.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, Field

MAX_RECORD_BYTES = 256 * 1024
MAX_INVESTIGATIONS = 10_000
GENESIS_HASH = "0" * 64


class InvestigationStore(Protocol):
    def get(
        self, tenant_id: str, incident_id: str, fingerprint: str
    ) -> dict[str, Any] | None: ...

    def get_by_incident(self, tenant_id: str, incident_id: str) -> dict[str, Any] | None: ...

    def list(self, tenant_id: str, limit: int, offset: int) -> list[dict[str, Any]]: ...

    def put(
        self,
        tenant_id: str,
        incident_id: str,
        fingerprint: str,
        result: dict[str, Any],
    ) -> dict[str, Any]: ...

    def count(self) -> int: ...


class _Entry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: int = 1
    sequence: int = Field(ge=0)
    tenant_id: str = Field(min_length=1, max_length=128)
    incident_id: str = Field(min_length=1, max_length=128)
    fingerprint: str = Field(min_length=64, max_length=64)
    recorded_at: str = Field(min_length=1, max_length=64)
    result: dict[str, Any]
    prev_hash: str = Field(min_length=64, max_length=64)
    hash: str = Field(min_length=64, max_length=64)


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


_HASH_FIELDS = (
    "schema_version",
    "sequence",
    "tenant_id",
    "incident_id",
    "fingerprint",
    "recorded_at",
    "result",
    "prev_hash",
)


def compute_hash(entry: dict[str, Any]) -> str:
    """Hash the chained fields only; the record's own hash is not included."""
    return hashlib.sha256(
        _canonical({key: entry[key] for key in _HASH_FIELDS})
    ).hexdigest()


def request_fingerprint(tenant_id: str, request: Any) -> str:
    """Stable fingerprint of the tenant and bounded request fields."""
    payload = {
        "tenant_id": tenant_id,
        "incident_id": request.incident_id,
        "summary": request.summary,
        "evidence": [item.model_dump(mode="json") for item in request.evidence],
        "diagnostics": list(request.diagnostics),
        "proposed_operation": request.proposed_operation,
        "playbook_version": request.playbook_version,
        "risk_class": request.risk_class,
        "verify": request.verify,
    }
    return hashlib.sha256(_canonical(payload)).hexdigest()


def _public(entry: _Entry) -> dict[str, Any]:
    return {
        "tenant_id": entry.tenant_id,
        "incident_id": entry.incident_id,
        "fingerprint": entry.fingerprint,
        "recorded_at": entry.recorded_at,
        "result": entry.result,
        "sequence": entry.sequence,
    }


class InMemoryInvestigationStore:
    def __init__(self, max_records: int = MAX_INVESTIGATIONS) -> None:
        if not 1 <= max_records <= MAX_INVESTIGATIONS:
            raise ValueError("max_records out of bounds")
        self._max = max_records
        self._entries: list[_Entry] = []
        self._lock = threading.Lock()

    def get(self, tenant_id: str, incident_id: str, fingerprint: str) -> dict[str, Any] | None:
        with self._lock:
            for entry in self._entries:
                if (
                    entry.tenant_id == tenant_id
                    and entry.incident_id == incident_id
                    and entry.fingerprint == fingerprint
                ):
                    return _public(entry)
        return None

    def get_by_incident(self, tenant_id: str, incident_id: str) -> dict[str, Any] | None:
        with self._lock:
            for entry in reversed(self._entries):
                if entry.tenant_id == tenant_id and entry.incident_id == incident_id:
                    return _public(entry)
        return None

    def list(self, tenant_id: str, limit: int, offset: int) -> list[dict[str, Any]]:
        bounded = max(0, min(limit, 100))
        start = max(0, min(offset, MAX_INVESTIGATIONS))
        with self._lock:
            matches = [entry for entry in self._entries if entry.tenant_id == tenant_id]
        return [_public(entry) for entry in matches[start : start + bounded]]

    def put(
        self, tenant_id: str, incident_id: str, fingerprint: str, result: dict[str, Any]
    ) -> dict[str, Any]:
        with self._lock:
            for entry in self._entries:
                if (
                    entry.tenant_id == tenant_id
                    and entry.incident_id == incident_id
                    and entry.fingerprint == fingerprint
                ):
                    return _public(entry)
            entry = self._make(tenant_id, incident_id, fingerprint, result)
            self._entries.append(entry)
            while len(self._entries) > self._max:
                self._entries.pop(0)
            return _public(entry)

    def _make(
        self, tenant_id: str, incident_id: str, fingerprint: str, result: dict[str, Any]
    ) -> _Entry:
        previous = self._entries[-1].hash if self._entries else GENESIS_HASH
        body = {
            "schema_version": 1,
            "sequence": len(self._entries),
            "tenant_id": tenant_id,
            "incident_id": incident_id,
            "fingerprint": fingerprint,
            "recorded_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "result": result,
            "prev_hash": previous,
        }
        body["hash"] = compute_hash(body)
        return _Entry.model_validate(body)

    def count(self) -> int:
        with self._lock:
            return len(self._entries)


class FileInvestigationStore(InMemoryInvestigationStore):
    """Append-only JSONL store with replay verification and atomic writes."""

    def __init__(self, path: str | Path, max_records: int = MAX_INVESTIGATIONS) -> None:
        super().__init__(max_records)
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._entries = self._replay()

    def _replay(self) -> list[_Entry]:
        if not self.path.exists():
            return []
        raw = self.path.read_bytes()
        if len(raw) > self._max * MAX_RECORD_BYTES:
            raise ValueError("investigation_store_too_large")
        lines = raw.splitlines(keepends=True)
        entries: list[_Entry] = []
        previous = GENESIS_HASH
        valid_length = 0
        for index, line in enumerate(lines):
            if not line.endswith(b"\n"):
                break  # torn tail
            if len(line) > MAX_RECORD_BYTES:
                raise ValueError("investigation_record_too_large")
            try:
                entry = _Entry.model_validate_json(line)
            except ValueError as error:
                raise ValueError(f"investigation_record_invalid:{index}") from error
            if entry.schema_version != 1 or entry.sequence != len(entries):
                raise ValueError("investigation_sequence_invalid")
            if entry.prev_hash != previous or entry.hash != compute_hash(entry.model_dump()):
                raise ValueError("investigation_hash_invalid")
            previous = entry.hash
            entries.append(entry)
            valid_length += len(line)
        if valid_length != len(raw):
            with self.path.open("r+b") as handle:
                handle.truncate(valid_length)
                handle.flush()
                os.fsync(handle.fileno())
        return entries[-self._max :]

    def put(
        self, tenant_id: str, incident_id: str, fingerprint: str, result: dict[str, Any]
    ) -> dict[str, Any]:
        with self._lock:
            for entry in self._entries:
                if (
                    entry.tenant_id == tenant_id
                    and entry.incident_id == incident_id
                    and entry.fingerprint == fingerprint
                ):
                    return _public(entry)
            entry = self._make(tenant_id, incident_id, fingerprint, result)
            line = entry.model_dump_json().encode() + b"\n"
            if len(line) > MAX_RECORD_BYTES:
                raise ValueError("investigation_record_too_large")
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            try:
                os.write(fd, line)
                os.fsync(fd)
            finally:
                os.close(fd)
            self._entries.append(entry)
            while len(self._entries) > self._max:
                self._entries.pop(0)
            self._rewrite_bounded()
            return _public(entry)

    def _rewrite_bounded(self) -> None:
        # Keep the file aligned with the bounded in-memory window.
        if len(self._entries) == self._max and self.path.exists():
            raw = b"".join(
                entry.model_dump_json().encode() + b"\n" for entry in self._entries
            )
            temporary = self.path.with_suffix(self.path.suffix + ".tmp")
            with temporary.open("wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self.path)
            os.chmod(self.path, 0o600)


def build_investigation_store(settings: Any) -> InvestigationStore:
    if settings.investigation_store_path:
        path = Path(settings.investigation_store_path)
        if not path.is_absolute() or len(str(path)) > 4_096:
            raise ValueError("investigation_store_path must be an absolute bounded path")
        return FileInvestigationStore(path, settings.investigation_max_records)
    return InMemoryInvestigationStore(settings.investigation_max_records)
