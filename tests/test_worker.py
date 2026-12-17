import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime

import orjson
import pytest
from redis.asyncio import Redis

from app.config import Settings
from app.schemas import EventIn
from app.worker import StreamWorker
from tests.conftest import FakeClickHouse


async def publish(redis: Redis, settings: Settings, n: int) -> None:
    for _ in range(n):
        event = EventIn(event_id=uuid.uuid4(), event_type="view", source="s", video_id="v")
        await redis.xadd(settings.stream_key, {"d": orjson.dumps(event.to_row(datetime.now(UTC)))})


async def wait_for(condition: Callable[[], Awaitable[bool]], limit: float = 3.0) -> None:
    deadline = asyncio.get_running_loop().time() + limit
    while not await condition():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition was not met in time")
        await asyncio.sleep(0.02)


@pytest.fixture
async def running_worker(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings
) -> AsyncIterator[StreamWorker]:
    worker = StreamWorker(redis, clickhouse, settings, consumer="w1")
    task = asyncio.create_task(worker.run())
    yield worker
    worker.stop()
    await asyncio.wait_for(task, timeout=5)


async def pending(redis: Redis, settings: Settings) -> int:
    summary = await redis.xpending(settings.stream_key, settings.consumer_group)
    return int(summary["pending"])


async def test_moves_events_to_clickhouse_in_batches(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings, running_worker: StreamWorker
) -> None:
    await publish(redis, settings, 250)

    async def all_inserted() -> bool:
        return len(clickhouse.rows) == 250

    await wait_for(all_inserted)
    # batch_max_size=100 -> at least 3 inserts, never one per event
    assert 3 <= len(clickhouse.tokens) < 250
    await wait_for(lambda: _zero(pending(redis, settings)))


async def _zero(value: Awaitable[int]) -> bool:
    return await value == 0


async def test_keeps_events_while_clickhouse_is_down(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings, running_worker: StreamWorker
) -> None:
    clickhouse.go_down()
    await publish(redis, settings, 30)
    await asyncio.sleep(0.3)

    assert clickhouse.rows == []
    assert await pending(redis, settings) == 30  # read, not acknowledged, not lost

    clickhouse.recover()

    async def all_inserted() -> bool:
        return len(clickhouse.rows) == 30

    await wait_for(all_inserted, limit=5)
    await wait_for(lambda: _zero(pending(redis, settings)))


async def test_rejected_batch_goes_to_dead_letters(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings, running_worker: StreamWorker
) -> None:
    clickhouse.reject()
    await publish(redis, settings, 5)

    async def in_dlq() -> bool:
        return await redis.xlen(settings.dlq_stream_key) == 5

    await wait_for(in_dlq, limit=8)
    await wait_for(lambda: _zero(pending(redis, settings)))


async def test_unparsable_entry_goes_to_dead_letters(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings, running_worker: StreamWorker
) -> None:
    await redis.xadd(settings.stream_key, {"d": b"{not json"})
    await publish(redis, settings, 2)

    async def done() -> bool:
        return len(clickhouse.rows) == 2 and await redis.xlen(settings.dlq_stream_key) == 1

    await wait_for(done)


async def test_graceful_stop_flushes_the_buffer(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings
) -> None:
    settings.batch_max_wait_seconds = 60  # the batch would never be due on its own
    worker = StreamWorker(redis, clickhouse, settings, consumer="w1")
    task = asyncio.create_task(worker.run())
    await publish(redis, settings, 10)
    await asyncio.sleep(0.2)
    assert clickhouse.rows == []

    worker.stop()
    await asyncio.wait_for(task, timeout=5)

    assert len(clickhouse.rows) == 10
    assert await pending(redis, settings) == 0


async def test_entries_of_a_dead_consumer_are_reclaimed(
    redis: Redis, clickhouse: FakeClickHouse, settings: Settings
) -> None:
    dead = StreamWorker(redis, clickhouse, settings, consumer="dead")
    await dead.ensure_group()
    await publish(redis, settings, 7)
    # "dead" reads the entries and crashes before inserting them.
    await redis.xreadgroup(settings.consumer_group, "dead", {settings.stream_key: ">"}, count=10)
    await asyncio.sleep(settings.claim_idle_ms / 1000 + 0.05)

    alive = StreamWorker(redis, clickhouse, settings, consumer="alive")
    task = asyncio.create_task(alive.run())

    async def all_inserted() -> bool:
        return len(clickhouse.rows) == 7

    await wait_for(all_inserted)
    alive.stop()
    await asyncio.wait_for(task, timeout=5)
