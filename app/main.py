from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request, Response, status
from fastapi.responses import ORJSONResponse
from pydantic import BaseModel, ValidationError
from redis.asyncio import Redis

from app.clickhouse import ClickHouse, ClickHouseError, ClickHouseUnavailable
from app.config import Settings, get_settings
from app.ingest import Ingestor, IngestResult
from app.metrics import INGEST_RESULTS, MetricsMiddleware, metrics
from app.schemas import EventIn, IngestResponse, VideoPage, VideoSort, VideoStats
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


def inline_schema(model: type[BaseModel]) -> dict[str, Any]:
    """JSON schema with its $defs inlined. openapi_extra is pasted into the
    OpenAPI document as is, and "#/$defs/..." would not resolve there
    (client generators fail on it)."""
    schema = model.model_json_schema()
    defs = schema.pop("$defs", {})

    def resolve(node: Any) -> Any:
        if isinstance(node, dict):
            ref = node.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/$defs/"):
                return resolve(defs[ref.removeprefix("#/$defs/")])
            return {key: resolve(value) for key, value in node.items()}
        if isinstance(node, list):
            return [resolve(item) for item in node]
        return node

    result: dict[str, Any] = resolve(schema)
    return result


def _ack(status_code: int, result: str, event_id: UUID) -> Response:
    body = b'{"status":"' + result.encode() + b'","event_id":"' + str(event_id).encode() + b'"}'
    return Response(body, status_code=status_code, media_type="application/json")


async def post_event(request: Request, deps: Deps) -> Response:
    """Hot path, so it skips two FastAPI conveniences (see the benchmark):
    the body is validated by pydantic-core straight from bytes instead of
    stdlib json -> dict -> model, and the answer is written as bytes instead of
    validating and serializing a response model."""
    try:
        event = EventIn.model_validate_json(await request.body())
    except ValidationError as exc:
        errors = exc.errors(include_url=False, include_context=False, include_input=False)
        return ORJSONResponse({"detail": errors}, status_code=422)

    result = await deps.ingestor.ingest(event, datetime.now(UTC))
    INGEST_RESULTS.labels(result.value).inc()
    match result:
        case IngestResult.ACCEPTED:
            return _ack(status.HTTP_202_ACCEPTED, "accepted", event.event_id)
        case IngestResult.DUPLICATE:
            # Not an error for the client: the event is already with us.
            return _ack(status.HTTP_200_OK, "duplicate", event.event_id)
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


async def list_videos(
    deps: Deps,
    hours: Annotated[int, Query(ge=1, le=24 * 7)] = 24,
    page: Annotated[int, Query(ge=1, le=10_000)] = 1,
    page_size: Annotated[int, Query(ge=1, le=500)] = 50,
    sort: VideoSort = VideoSort.VIEWS,
    order: Annotated[str, Query(pattern="^(asc|desc)$")] = "desc",
    q: Annotated[str, Query(max_length=64, description="video_id prefix")] = "",
    min_views: Annotated[int, Query(ge=0)] = 0,
) -> VideoPage:
    """Per-video totals for the dashboard, paginated on the server."""
    try:
        return await deps.stats.list_videos(
            hours=hours,
            page=page,
            page_size=page_size,
            sort=sort,
            descending=order == "desc",
            prefix=q,
            min_views=min_views,
        )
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
        response_model=None,
        responses={
            202: {"model": IngestResponse, "description": "Accepted"},
            200: {"model": IngestResponse, "description": "Duplicate event_id, ignored"},
            422: {"description": "Validation error"},
            429: {"description": "Rate limit for the source"},
            503: {"description": "Queue is full (backpressure)"},
        },
        # The body is read by hand, so describe it for /docs explicitly.
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {"application/json": {"schema": inline_schema(EventIn)}},
            }
        },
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
    app.add_api_route("/videos", list_videos, methods=["GET"], tags=["stats"])
    app.add_api_route("/healthz", healthz, methods=["GET"], tags=["ops"])
    app.add_api_route("/readyz", readyz, methods=["GET"], tags=["ops"])
    app.add_route("/metrics", metrics, include_in_schema=False)
    return app


app = create_app()
