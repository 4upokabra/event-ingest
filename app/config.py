import socket
from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All settings come from env vars with the INGEST_ prefix (see .env.example)."""

    model_config = SettingsConfigDict(env_prefix="INGEST_", extra="ignore")

    redis_url: str = "redis://localhost:6379/0"

    clickhouse_url: str = "http://localhost:8123"
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    clickhouse_database: str = "events"
    clickhouse_timeout_seconds: float = 5.0

    stream_key: str = "events:stream"
    dlq_stream_key: str = "events:dlq"
    consumer_group: str = "ch-writers"

    # Idempotency window: a repeated event_id within this period is dropped.
    dedup_ttl_seconds: int = 24 * 3600
    # Fixed one-second window per source.
    rate_limit_per_second: int = 1000
    # Backpressure: when the stream is this long, POST /events answers 503.
    max_stream_length: int = 2_000_000

    stats_cache_ttl_seconds: int = 30
    enable_direct_endpoint: bool = True

    # Worker
    batch_max_size: int = 1000
    batch_max_wait_seconds: float = 1.0
    claim_idle_ms: int = 60_000
    max_insert_attempts: int = 5
    worker_metrics_port: int = 9101
    worker_name: str = Field(default_factory=socket.gethostname)


@lru_cache
def get_settings() -> Settings:
    return Settings()
