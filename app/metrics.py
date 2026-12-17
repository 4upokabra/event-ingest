"""Prometheus metrics.

The API runs as several gunicorn workers, so it uses prometheus_client's
multiprocess mode (PROMETHEUS_MULTIPROC_DIR): each process writes its values
to files, and /metrics sums them up. The stream worker is a single process
and serves its own /metrics on INGEST_WORKER_METRICS_PORT.
"""

import os
import time

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
    multiprocess,
)
from starlette.requests import Request
from starlette.responses import Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

LATENCY_BUCKETS = (0.001, 0.0025, 0.005, 0.0075, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5)

# --- API ---
HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram(
    "http_request_duration_seconds",
    "Time from the first byte of the request to the response, inside the app",
    ["method", "route"],
    buckets=LATENCY_BUCKETS,
)
INGEST_RESULTS = Counter("ingest_events_total", "POST /events results", ["result"])
STATS_CACHE = Counter("stats_cache_total", "GET /stats cache lookups", ["result"])

# --- stream worker ---
STREAM_LENGTH = Gauge("ingest_stream_length", "Entries in the Redis stream (XLEN)")
STREAM_PENDING = Gauge("ingest_stream_pending", "Read but not yet acknowledged entries")
STREAM_LAG = Gauge("ingest_stream_lag", "Entries not yet delivered to the consumer group")
BATCH_SIZE = Histogram(
    "ingest_batch_size", "Rows per ClickHouse insert", buckets=(1, 10, 50, 100, 250, 500, 1000)
)
INSERT_SECONDS = Histogram(
    "ingest_insert_duration_seconds", "ClickHouse insert time", buckets=LATENCY_BUCKETS
)
INSERTED = Counter("ingest_events_inserted_total", "Rows written to ClickHouse")
INSERT_ERRORS = Counter("ingest_insert_errors_total", "Failed inserts", ["kind"])
DEAD_LETTERS = Counter("ingest_dead_letters_total", "Rows moved to the dead letter stream")


class MetricsMiddleware:
    """Pure ASGI middleware: cheaper than BaseHTTPMiddleware on the hot path."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        status = 500
        start = time.perf_counter()

        async def send_wrapper(message: Message) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            # The router puts the matched endpoint into the scope: label by the
            # handler name, not the raw path, or /stats/{id} explodes cardinality.
            endpoint = scope.get("endpoint")
            route = getattr(endpoint, "__name__", "unmatched")
            if route != "metrics":
                method = scope["method"]
                HTTP_LATENCY.labels(method, route).observe(time.perf_counter() - start)
                HTTP_REQUESTS.labels(method, route, str(status)).inc()


def metrics(_: Request) -> Response:
    if "PROMETHEUS_MULTIPROC_DIR" in os.environ:
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)  # type: ignore[no-untyped-call]
        data = generate_latest(registry)
    else:
        data = generate_latest()
    return Response(data, media_type=CONTENT_TYPE_LATEST)
