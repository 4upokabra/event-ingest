import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from app.config import Settings
from app.main import create_app
from tests.conftest import FakeClickHouse


def make_event(**overrides: Any) -> dict[str, Any]:
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "view",
        "source": "partner_a",
        "video_id": "v1",
        "watch_seconds": 42,
        "rating": 5,
    }
    event.update(overrides)
    return event


@pytest.fixture
async def app(
    settings: Settings, redis: Redis, clickhouse: FakeClickHouse
) -> AsyncIterator[FastAPI]:
    app = create_app(settings, redis=redis, clickhouse=clickhouse)  # type: ignore[arg-type]
    async with app.router.lifespan_context(app):
        yield app


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_accepts_event_and_writes_to_stream(
    client: httpx.AsyncClient, redis: Redis, settings: Settings
) -> None:
    response = await client.post("/events", json=make_event())

    assert response.status_code == 202
    assert response.json()["status"] == "accepted"
    assert await redis.xlen(settings.stream_key) == 1


async def test_duplicate_event_is_not_written_twice(
    client: httpx.AsyncClient, redis: Redis, settings: Settings
) -> None:
    event = make_event()

    first = await client.post("/events", json=event)
    second = await client.post("/events", json=event)

    assert first.status_code == 202
    assert second.status_code == 200
    assert second.json()["status"] == "duplicate"
    assert await redis.xlen(settings.stream_key) == 1


@pytest.mark.parametrize(
    "patch",
    [
        {"rating": 6},
        {"event_type": "purchase"},
        {"source": "Bad Source!"},
        {"event_id": "not-a-uuid"},
        {"unknown_field": 1},
        {"ts": "2001-01-01T00:00:00Z"},
    ],
)
async def test_rejects_invalid_event(client: httpx.AsyncClient, patch: dict[str, Any]) -> None:
    response = await client.post("/events", json=make_event(**patch))
    assert response.status_code == 422


async def test_rate_limit_per_source(
    settings: Settings, redis: Redis, clickhouse: FakeClickHouse
) -> None:
    settings.rate_limit_per_second = 3
    app = create_app(settings, redis=redis, clickhouse=clickhouse)  # type: ignore[arg-type]
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client,
    ):
        codes = [(await client.post("/events", json=make_event())).status_code for _ in range(5)]
        other_source = await client.post("/events", json=make_event(source="partner_b"))

    # Two windows may be crossed during the loop, so allow 3 or more accepted.
    assert codes.count(202) >= 3
    assert 429 in codes
    assert other_source.status_code == 202


async def test_backpressure_when_stream_is_full(
    settings: Settings, redis: Redis, clickhouse: FakeClickHouse
) -> None:
    settings.max_stream_length = 2
    app = create_app(settings, redis=redis, clickhouse=clickhouse)  # type: ignore[arg-type]
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client,
    ):
        codes = [(await client.post("/events", json=make_event())).status_code for _ in range(3)]

    assert codes == [202, 202, 503]


async def test_direct_endpoint_inserts_one_row(
    client: httpx.AsyncClient, clickhouse: FakeClickHouse
) -> None:
    response = await client.post("/events/direct", json=make_event(video_id="v9"))
    # FakeClickHouse ignores the table name; the real target is events_direct.

    assert response.status_code == 201
    assert clickhouse.rows[0]["video_id"] == "v9"


async def test_stats_are_cached(client: httpx.AsyncClient, clickhouse: FakeClickHouse) -> None:
    clickhouse.select_result = [
        {
            "hour": "2026-12-18 10:00:00",
            "views": "10",
            "clicks": "2",
            "rating_sum": "40",
            "rating_cnt": "10",
            "watch_seconds": "600",
        },
        {
            "hour": "2026-12-18 11:00:00",
            "views": "5",
            "clicks": "0",
            "rating_sum": "0",
            "rating_cnt": "0",
            "watch_seconds": "100",
        },
    ]

    first = await client.get("/stats/v1")
    second = await client.get("/stats/v1")

    assert first.status_code == 200
    body = first.json()
    assert body["total_views"] == 15
    assert body["avg_rating"] == 4.0
    assert body["series"][1]["avg_rating"] is None
    assert body["cached"] is False
    assert second.json()["cached"] is True
    assert clickhouse.select_calls == 1


async def test_videos_page(client: httpx.AsyncClient, clickhouse: FakeClickHouse) -> None:
    clickhouse.select_result = [
        {"video_id": "v2", "views": "9", "clicks": "1", "rating_sum": "8",
         "rating_cnt": "2", "watch_seconds": "90", "total": "41"},
    ]  # fmt: skip

    response = await client.get("/videos?page=3&page_size=1&sort=avg_rating&order=asc&q=v")

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 41
    assert body["page"] == 3
    assert body["items"][0] == {
        "video_id": "v2", "views": 9, "clicks": 1, "avg_rating": 4.0, "watch_seconds": 90,
    }  # fmt: skip


@pytest.mark.parametrize("query", ["sort=video_id", "order=sideways", "page=0", "page_size=1000"])
async def test_videos_rejects_bad_params(client: httpx.AsyncClient, query: str) -> None:
    assert (await client.get(f"/videos?{query}")).status_code == 422


async def test_stats_return_503_when_clickhouse_is_down(
    client: httpx.AsyncClient, clickhouse: FakeClickHouse
) -> None:
    clickhouse.go_down()
    response = await client.get("/stats/v1")
    assert response.status_code == 503


def test_openapi_has_no_dangling_refs() -> None:
    import json

    document = json.dumps(create_app().openapi())
    assert "#/$defs/" not in document  # generated clients cannot resolve these
    assert '"event_type"' in document


async def test_health_and_metrics(client: httpx.AsyncClient) -> None:
    await client.post("/events", json=make_event())

    assert (await client.get("/healthz")).status_code == 200
    assert (await client.get("/readyz")).json() == {"status": "ready"}
    metrics = (await client.get("/metrics")).text
    assert 'ingest_events_total{result="accepted"}' in metrics
    assert 'route="post_event"' in metrics
