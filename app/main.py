from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, Response, status
from fastapi.responses import ORJSONResponse
from redis.asyncio import Redis

from app.clickhouse import ClickHouse, ClickHouseError, ClickHouseUnavailable
from app.config import Settings, get_settings
from app.ingest import Ingestor, IngestResult
from app.metrics import INGEST_RESULTS, MetricsMiddleware, metrics
from app.schemas import EventIn, IngestResponse, VideoStats
from app.stats import StatsService


@dataclass
class Container:
    settings: Settings
    redis: Redis
    clickhouse: ClickHouse
    ingestor: Ingestor
    stats: StatsService


def get_container(request: Request) -> Container:
    container: Container = request.app.state.container
    return container


Deps = Annotated[Container, Depends(get_container)]


async def post_event(event: EventIn, response: Response, deps: Deps) -> IngestResponse:
    result = await deps.ingestor.ingest(event, datetime.now(UTC))
    INGEST_RESULTS.labels(result.value).inc()
    match result:
        case IngestResult.ACCEPTED:
            return IngestResponse(status="accepted", event_id=event.event_id)
        case IngestResult.DUPLICATE:
            # Not an error for the client: the event is already with us.
            response.status_code = status.HTTP_200_OK
            return IngestResponse(status="duplicate", event_id=event.event_id)
        case IngestResult.RATE_LIMITED:
            raise HTTPException(
                status.HTTP_429_TOO_MANY_REQUESTS,
                "rate limit exceeded for this source",
                headers={"Retry-After": "1"},
            )
        case IngestResult.BACKPRESSURE:
            raise HTTPException(
                status.HTTP_503_SERVICE_UNAVAILABLE,
                "ingestion queue is full, retry later",
                headers={"Retry-After": "5"},
            )


async def post_event_direct(event: EventIn, deps: Deps) -> IngestResponse:
    """Baseline for the benchmark: one synchronous INSERT per request."""
    try:
        await deps.clickhouse.insert_rows("events_direct", [event.to_row(datetime.now(UTC))])
    except ClickHouseUnavailable as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "storage unavailable") from exc
    except ClickHouseError as exc:  # e.g. TOO_MANY_PARTS under per-request inserts
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "storage rejected the insert"
        ) from exc
    return IngestResponse(status="accepted", event_id=event.event_id)


async def get_stats(
    video_id: Annotated[str, Path(min_length=1, max_length=64)],
    deps: Deps,
    hours: Annotated[int, Query(ge=1, le=24 * 7)] = 24,
) -> VideoStats:
    try:
        return await deps.stats.get(video_id, hours)
    except ClickHouseUnavailable as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, "storage unavailable") from exc


async def healthz() -> dict[str, str]:
    """Liveness: the process answers. Dependencies are not checked on purpose."""
    return {"status": "ok"}


async def readyz(deps: Deps, response: Response) -> dict[str, str]:
    """Readiness: without Redis the service cannot accept events."""
    try:
        await deps.redis.ping()
    except Exception:  # any failure means "not ready"
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "redis unavailable"}
    return {"status": "ready"}


def create_app(
    settings: Settings | None = None,
    *,
    redis: Redis | None = None,
    clickhouse: ClickHouse | None = None,
) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        r = redis or Redis.from_url(settings.redis_url, max_connections=512)
        ch = clickhouse or ClickHouse.from_settings(settings)
        app.state.container = Container(
            settings=settings,
            redis=r,
            clickhouse=ch,
            ingestor=Ingestor(r, settings),
            stats=StatsService(r, ch, settings),
        )
        yield
        if clickhouse is None:
            await ch.aclose()
        if redis is None:
            await r.aclose()

    app = FastAPI(
        title="event-ingest",
        version="0.1.0",
        default_response_class=ORJSONResponse,
        lifespan=lifespan,
    )
    app.add_middleware(MetricsMiddleware)

    app.add_api_route(
        "/events",
        post_event,
        methods=["POST"],
        status_code=status.HTTP_202_ACCEPTED,
        responses={200: {"description": "Duplicate event_id, ignored"}, 429: {}, 503: {}},
        tags=["events"],
    )
    if settings.enable_direct_endpoint:
        app.add_api_route(
            "/events/direct",
            post_event_direct,
            methods=["POST"],
            status_code=status.HTTP_201_CREATED,
            tags=["benchmark"],
        )
    app.add_api_route("/stats/{video_id}", get_stats, methods=["GET"], tags=["stats"])
    app.add_api_route("/healthz", healthz, methods=["GET"], tags=["ops"])
    app.add_api_route("/readyz", readyz, methods=["GET"], tags=["ops"])
    app.add_route("/metrics", metrics, include_in_schema=False)
    return app


app = create_app()
