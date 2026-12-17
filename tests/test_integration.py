"""Runs against real Redis and ClickHouse (CI services or docker compose).

REDIS_URL=redis://localhost:6379/0 CLICKHOUSE_URL=http://localhost:8123 pytest -m integration
"""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import orjson
import pytest
from redis.asyncio import Redis

from app.clickhouse import ClickHouse
from app.config import Settings
from app.migrate import migrate
from app.schemas import EventIn, VideoSort
from app.stats import StatsService
from app.worker import StreamWorker

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not (os.getenv("REDIS_URL") and os.getenv("CLICKHOUSE_URL")),
        reason="REDIS_URL and CLICKHOUSE_URL are not set",
    ),
]


@pytest.fixture
async def ch(settings: Settings) -> AsyncIterator[ClickHouse]:
    settings.clickhouse_user = os.getenv("CLICKHOUSE_USER", "default")
    settings.clickhouse_password = os.getenv("CLICKHOUSE_PASSWORD", "")
    await migrate(settings)
    client = ClickHouse.from_settings(settings)
    await client.execute("TRUNCATE TABLE events")
    await client.execute("TRUNCATE TABLE video_stats_hourly")
    yield client
    await client.aclose()


def event(video_id: str, event_type: str = "view", rating: int | None = None) -> EventIn:
    return EventIn(
        event_id=uuid.uuid4(),
        event_type=event_type,  # type: ignore[arg-type]
        source="it",
        video_id=video_id,
        rating=rating,
        watch_seconds=10,
    )


async def test_worker_writes_and_materialized_view_aggregates(
    redis: Redis, ch: ClickHouse, settings: Settings
) -> None:
    now = datetime.now(UTC)
    events = [event("vid", "view", 4), event("vid", "view", 2), event("vid", "click")]
    for e in events:
        await redis.xadd(settings.stream_key, {"d": orjson.dumps(e.to_row(now))})

    worker = StreamWorker(redis, ch, settings, consumer="it")
    task = asyncio.create_task(worker.run())
    for _ in range(100):
        rows = await ch.select("SELECT count() AS c FROM events")
        if int(rows[0]["c"]) == 3:
            break
        await asyncio.sleep(0.05)
    worker.stop()
    await task

    stats = await StatsService(redis, ch, settings).get("vid", hours=2)
    assert stats.total_views == 2
    assert stats.total_clicks == 1
    assert stats.avg_rating == 3.0


async def test_videos_are_paginated_and_sorted_in_clickhouse(
    redis: Redis, ch: ClickHouse, settings: Settings
) -> None:
    now = datetime.now(UTC)
    rows = [event(f"pg{i}").to_row(now) for i in range(5) for _ in range(i + 1)]
    await ch.insert_rows("events", rows)
    service = StatsService(redis, ch, settings)

    first = await service.list_videos(
        hours=2, page=1, page_size=2, sort=VideoSort.VIEWS, descending=True,
        prefix="pg", min_views=2,
    )  # fmt: skip
    second = await service.list_videos(
        hours=2, page=2, page_size=2, sort=VideoSort.VIEWS, descending=True,
        prefix="pg", min_views=2,
    )  # fmt: skip

    assert first.total == 4  # pg0 has a single view and is filtered out
    assert [v.video_id for v in first.items] == ["pg4", "pg3"]
    assert [v.video_id for v in second.items] == ["pg2", "pg1"]


async def test_insert_with_same_token_is_deduplicated(ch: ClickHouse) -> None:
    rows = [event("dup").to_row(datetime.now(UTC)) for _ in range(5)]

    await ch.insert_rows("events", rows, dedup_token="batch-1")
    await ch.insert_rows("events", rows, dedup_token="batch-1")  # retry after a "crash"

    result = await ch.select("SELECT count() AS c FROM events WHERE video_id = 'dup'")
    assert int(result[0]["c"]) == 5


async def test_query_parameters_are_not_sql(ch: ClickHouse) -> None:
    rows = await ch.select(
        "SELECT count() AS c FROM events WHERE video_id = {v:String}",
        {"v": "x' OR 1=1 --"},
    )
    assert int(rows[0]["c"]) == 0
