"""Domain exceptions mapped to safe HTTP/SSE errors."""

from __future__ import annotations


class AiAnalystError(Exception):
    """Base class for safe, categorized failures."""

    category = "internal"


class RetrievalUnavailable(AiAnalystError):
    category = "retrieval_unavailable"


class EmbeddingSchemaMismatch(AiAnalystError):
    category = "embedding_schema_mismatch"


class EmbeddingError(AiAnalystError):
    category = "embedding_error"


class ProviderError(AiAnalystError):
    """A provider failure with a safe category, never the upstream body."""

    def __init__(self, category: str, message: str = "The model provider failed.") -> None:
        super().__init__(message)
        self.category = category


class ProviderBusy(AiAnalystError):
    category = "provider_busy"


class QuotaExceeded(AiAnalystError):
    category = "quota_exceeded"


class RunbookVersionConflict(AiAnalystError):
    category = "runbook_version_conflict"


class RequestTimeout(AiAnalystError):
    category = "request_timeout"


class ClientDisconnected(AiAnalystError):
    category = "client_disconnected"
