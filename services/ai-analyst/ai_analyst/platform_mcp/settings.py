"""Environment configuration for the standalone Platform MCP server."""

from __future__ import annotations

from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_FIXTURE_PATH = Path(__file__).resolve().parents[2] / "data" / "diagnostics" / "fixture.json"


class PlatformMCPSettings(BaseSettings):
    """Settings for the MCP process and its restricted diagnostic adapters."""

    model_config = SettingsConfigDict(
        env_prefix="PLATFORM_MCP_",
        env_file=None,
        case_sensitive=False,
        extra="ignore",
    )

    app_env: str = Field(default="local", min_length=1, max_length=32)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    backend: Literal["fixture", "live"] = "fixture"

    # The process is launched by the trusted host for one tenant. Tenant IDs
    # are never accepted from model tool arguments. The value is used only for
    # redacted diagnostics in this increment.
    scope_tenant: str = Field(
        default="tenant-alpha", min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._:-]+$"
    )
    allowed_consumer_groups: str = "ingestion-service-consumer,detection-engine"
    allowed_error_sources: str = "checkout-api,payment-api,ingestion-service"

    fixture_path: Path = DEFAULT_FIXTURE_PATH
    kafka_bootstrap_servers: str = "127.0.0.1:9092"
    kafka_client_id: str = "platform-mcp-diagnostics"
    kafka_timeout_seconds: float = Field(default=3.0, gt=0, le=10)
    mysql_host: str = "127.0.0.1"
    mysql_port: int = Field(default=3306, ge=1, le=65535)
    mysql_database: str = Field(default="incidents", min_length=1, max_length=64)
    mysql_user: str | None = Field(default=None, max_length=64)
    mysql_password: SecretStr | None = None
    mysql_timeout_seconds: float = Field(default=3.0, gt=0, le=10)

    tool_timeout_seconds: float = Field(default=4.0, gt=0, le=10)
    max_kafka_partitions: int = Field(default=50, ge=1, le=200)
    max_lock_rows: int = Field(default=25, ge=1, le=100)
    max_error_rows: int = Field(default=100, ge=1, le=100)
    max_output_chars: int = Field(default=12_000, ge=1000, le=64_000)

    # Optional Streamable HTTP transport. stdio is the local/default path.
    http_host: str = "127.0.0.1"
    http_port: int = Field(default=8091, ge=1, le=65535)
    http_path: str = Field(default="/mcp", pattern=r"^/[A-Za-z0-9._/-]+$")
    http_auth_token: SecretStr | None = None

    @field_validator("kafka_bootstrap_servers")
    @classmethod
    def _require_bootstrap_servers(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("kafka bootstrap servers must not be empty")
        return value

    @field_validator("http_auth_token")
    @classmethod
    def _http_token_is_not_trivial(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and len(value.get_secret_value()) < 16:
            raise ValueError("PLATFORM_MCP_HTTP_AUTH_TOKEN must be at least 16 characters")
        return value

    @field_validator("fixture_path")
    @classmethod
    def _fixture_is_local_file(cls, value: Path) -> Path:
        if not value.is_absolute():
            value = (Path.cwd() / value).resolve()
        return value

    @model_validator(mode="after")
    def _validate_live_backend(self) -> PlatformMCPSettings:
        if not self.consumer_groups:
            raise ValueError("at least one allowed consumer group is required")
        if not self.error_sources:
            raise ValueError("at least one allowed error source is required")
        if self.backend == "live":
            if not self.mysql_user or self.mysql_password is None:
                raise ValueError(
                    "live backend requires PLATFORM_MCP_MYSQL_USER and PLATFORM_MCP_MYSQL_PASSWORD"
                )
            if self.mysql_password.get_secret_value() == "":
                raise ValueError("PLATFORM_MCP_MYSQL_PASSWORD must not be empty")
        return self

    @property
    def consumer_groups(self) -> tuple[str, ...]:
        return tuple(
            item.strip() for item in self.allowed_consumer_groups.split(",") if item.strip()
        )

    @property
    def error_sources(self) -> tuple[str, ...]:
        return tuple(item.strip() for item in self.allowed_error_sources.split(",") if item.strip())

    def redacted_summary(self) -> dict[str, object]:
        return {
            "app_env": self.app_env,
            "backend": self.backend,
            "scope_tenant_present": bool(self.scope_tenant),
            "allowed_consumer_groups": list(self.consumer_groups),
            "allowed_error_sources": list(self.error_sources),
            "kafka_bootstrap_configured": bool(self.kafka_bootstrap_servers),
            "mysql_host": self.mysql_host,
            "mysql_port": self.mysql_port,
            "mysql_database": self.mysql_database,
            "mysql_user_configured": self.mysql_user is not None,
            "mysql_password_configured": self.mysql_password is not None,
            "tool_timeout_seconds": self.tool_timeout_seconds,
            "http_transport_configured": self.http_auth_token is not None,
            "http_url": _safe_http_url(self.http_host, self.http_port, self.http_path),
        }


def _safe_http_url(host: str, port: int, path: str) -> str:
    # Host is configuration, not a user-supplied URL. Do not include any
    # userinfo or query string.
    parsed = urlsplit(f"http://{host}:{port}{path}")
    return f"{parsed.scheme}://{parsed.hostname}:{parsed.port}{parsed.path}"
