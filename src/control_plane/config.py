from __future__ import annotations

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings sourced from environment variables."""

    model_config = SettingsConfigDict(env_prefix="", case_sensitive=False, extra="ignore")

    database_url: str = Field(alias="DATABASE_URL", repr=False)
    rabbitmq_url: str = Field(alias="RABBITMQ_URL", repr=False)
    api_access_token: str = Field(default="", alias="API_ACCESS_TOKEN", repr=False)
    api_readonly_token: str = Field(default="", alias="API_READONLY_TOKEN", repr=False)
    api_client_secret: str = Field(default="", alias="API_CLIENT_SECRET", repr=False)
    auth_protect_probes: bool = Field(default=False, alias="AUTH_PROTECT_PROBES")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")
    outbox_poll_interval_seconds: float = Field(
        default=0.5, gt=0.01, le=60.0, alias="OUTBOX_POLL_INTERVAL_SECONDS"
    )
    outbox_batch_size: int = Field(default=50, ge=1, le=500, alias="OUTBOX_BATCH_SIZE")
    consumer_prefetch_count: int = Field(default=10, ge=1, le=200, alias="CONSUMER_PREFETCH_COUNT")
    db_pool_size: int = Field(default=10, ge=1, le=100, alias="DB_POOL_SIZE")
    db_max_overflow: int = Field(default=20, ge=0, le=200, alias="DB_MAX_OVERFLOW")
    db_pool_recycle_seconds: int = Field(default=1800, ge=60, alias="DB_POOL_RECYCLE_SECONDS")
    db_statement_timeout_ms: int = Field(
        default=15_000, ge=1000, le=300_000, alias="DB_STATEMENT_TIMEOUT_MS"
    )
    db_lock_timeout_ms: int = Field(default=5_000, ge=500, le=60_000, alias="DB_LOCK_TIMEOUT_MS")
    max_request_body_bytes: int = Field(
        default=65_536, ge=1024, le=10_485_760, alias="MAX_REQUEST_BODY_BYTES"
    )
    max_message_bytes: int = Field(default=65_536, ge=1024, le=1_048_576, alias="MAX_MESSAGE_BYTES")
    readiness_timeout_seconds: float = Field(
        default=2.0, gt=0.1, le=30.0, alias="READINESS_TIMEOUT_SECONDS"
    )
    rate_limit_enabled: bool = Field(default=True, alias="RATE_LIMIT_ENABLED")
    rate_limit_window_seconds: float = Field(
        default=60.0, gt=0.0, le=3600.0, alias="RATE_LIMIT_WINDOW_SECONDS"
    )
    rate_limit_read_requests: int = Field(
        default=120, ge=1, le=100_000, alias="RATE_LIMIT_READ_REQUESTS"
    )
    rate_limit_write_requests: int = Field(
        default=30, ge=1, le=100_000, alias="RATE_LIMIT_WRITE_REQUESTS"
    )
    rate_limit_probe_requests: int = Field(
        default=300, ge=1, le=100_000, alias="RATE_LIMIT_PROBE_REQUESTS"
    )
    rate_limit_max_buckets: int = Field(
        default=10_000, ge=100, le=1_000_000, alias="RATE_LIMIT_MAX_BUCKETS"
    )

    @model_validator(mode="after")
    def validate_auth_credentials(self) -> Settings:
        if not (
            self.api_access_token.strip()
            or self.api_readonly_token.strip()
            or self.api_client_secret.strip()
        ):
            raise ValueError(
                "At least one of API_ACCESS_TOKEN, API_READONLY_TOKEN, "
                "or API_CLIENT_SECRET must be set"
            )
        return self
