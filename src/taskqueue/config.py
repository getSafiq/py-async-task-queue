"""Environment-driven configuration for taskqueue."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables prefixed with TASKQUEUE_."""

    model_config = SettingsConfigDict(
        env_prefix="TASKQUEUE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    redis_url: str = Field(default="redis://localhost:6379/0", description="Redis connection URL")
    queue_prefix: str = Field(default="tq", description="Redis key namespace prefix")
    default_queue: str = Field(default="default", description="Default queue name")
    default_max_retries: int = Field(default=3, ge=0, le=50)
    base_backoff_seconds: float = Field(default=1.0, gt=0.0)
    max_backoff_seconds: float = Field(default=300.0, gt=0.0)
    visibility_timeout_seconds: float = Field(default=60.0, gt=0.0)
    default_task_timeout_seconds: float = Field(default=30.0, gt=0.0)
    worker_concurrency: int = Field(default=8, ge=1, le=512)
    poll_interval_seconds: float = Field(default=0.1, gt=0.0)
    scheduler_interval_seconds: float = Field(default=0.5, gt=0.0)
    heartbeat_interval_seconds: float = Field(default=5.0, gt=0.0)
    heartbeat_ttl_seconds: int = Field(default=15, ge=5)
    idempotency_ttl_seconds: int = Field(default=3600, ge=1)
    result_ttl_seconds: int | None = Field(
        default=None,
        ge=1,
        description="TTL (seconds) for finished task records; None keeps them forever",
    )
    log_level: str = Field(default="INFO")
    api_host: str = Field(default="0.0.0.0")
    api_port: int = Field(default=8000, ge=1, le=65535)
