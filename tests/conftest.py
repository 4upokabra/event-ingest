import asyncio
import os
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

import fakeredis
import pytest
from redis.asyncio import Redis

from app.clickhouse import ClickHouseError, ClickHouseUnavailable
from app.config import Settings


@pytest.fixture
def settings() -> Settings:
    return Settings(
        stream_key="test:stream",
        dlq_stream_key="test:dlq",
        consumer_group="test-group",
        batch_max_size=100,
        batch_max_wait_seconds=0.05,
        rate_limit_per_second=1000,
        claim_idle_ms=50,
        max_insert_attempts=3,
        clickhouse_url=os.getenv("CLICKHOUSE_URL", "http://localhost:8123"),
        clickhouse_database="events_test",
    )


class BlockingFakeRedis(fakeredis.FakeAsyncRedis):
    """fakeredis ignores BLOCK in XREADGROUP and returns at once, which turns
    the worker loop into a busy loop that never yields. Emulate blocking."""

    async def xreadgroup(self, *args: Any, block: int | None = None, **kwargs: Any) -> Any:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + (block or 0) / 1000
        while True:
            result = await super().xreadgroup(*args, **kwargs)
            if result or not block or loop.time() >= deadline:
                return result
            await asyncio.sleep(0.005)


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    """Real Redis when REDIS_URL is set (CI), fakeredis with Lua otherwise."""
    url = os.getenv("REDIS_URL")
    client: Redis = Redis.from_url(url) if url else BlockingFakeRedis()
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


class FakeClickHouse:
    """In-memory stand-in: records inserts, can be told to fail."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.tokens: list[str | None] = []
        self.fail_with: Exception | None = None
        self.select_result: list[dict[str, Any]] = []
        self.select_calls = 0

    async def insert_rows(
        self, table: str, rows: Sequence[Mapping[str, Any]], dedup_token: str | None = None
    ) -> None:
        if self.fail_with:
            raise self.fail_with
        if dedup_token is not None and dedup_token in self.tokens:
            return  # what ClickHouse does with insert_deduplication_token
        self.tokens.append(dedup_token)
        self.rows.extend(dict(r) for r in rows)

    async def select(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.select_calls += 1
        if self.fail_with:
            raise self.fail_with
        return self.select_result

    async def ping(self) -> bool:
        return self.fail_with is None

    async def aclose(self) -> None:
        return None

    def go_down(self) -> None:
        self.fail_with = ClickHouseUnavailable("connection refused")

    def reject(self) -> None:
        self.fail_with = ClickHouseError("Cannot parse input")

    def recover(self) -> None:
        self.fail_with = None


@pytest.fixture
def clickhouse() -> FakeClickHouse:
    return FakeClickHouse()
