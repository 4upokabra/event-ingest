"""Stream worker: Redis Stream -> ClickHouse in batches.

Delivery is at-least-once:
  1. XREADGROUP gives entries to this consumer; they sit in the group's
     pending list (PEL) until acknowledged.
  2. The batch is inserted into ClickHouse with a dedup token.
  3. Only then XACK. If the process dies between 2 and 3, another worker
     reclaims the entries with XAUTOCLAIM and the retried insert with the same
     batch is deduplicated by ClickHouse.

If ClickHouse is down, the worker stops reading and retries the same batch
with exponential backoff; new events keep piling up in the stream, and the API
answers 503 once the stream reaches INGEST_MAX_STREAM_LENGTH (backpressure).

Run as `python -m app.worker`.
"""

import asyncio
import contextlib
import logging
import random
import signal
import time
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

import orjson
from prometheus_client import start_http_server
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from app.batcher import Batcher
from app.clickhouse import ClickHouse, ClickHouseError, ClickHouseUnavailable
from app.config import Settings, get_settings
from app.metrics import (
    BATCH_SIZE,
    DEAD_LETTERS,
    INSERT_ERRORS,
    INSERT_SECONDS,
    INSERTED,
    STREAM_LAG,
    STREAM_LENGTH,
    STREAM_PENDING,
)

log = logging.getLogger("worker")

MAINTENANCE_INTERVAL = 5.0
# Retries while ClickHouse is down. A longer cap is gentler on a recovering
# server but delays delivery after it is back (30 s cap: ~18 s in the benchmark).
MAX_BACKOFF = 10.0
MAX_BLOCK = 1.0


class Sink(Protocol):
    async def insert_rows(
        self, table: str, rows: Sequence[Mapping[str, Any]], dedup_token: str | None = None
    ) -> None: ...


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class StreamWorker:
    def __init__(
        self, redis: Redis, sink: Sink, settings: Settings, consumer: str | None = None
    ) -> None:
        self._redis = redis
        self._sink = sink
        self._s = settings
        self._consumer = consumer or settings.worker_name
        self._batch = Batcher(settings.batch_max_size, settings.batch_max_wait_seconds)
        self._stopping = asyncio.Event()
        self._failed_attempts = 0
        self._last_maintenance = 0.0

    def stop(self) -> None:
        log.info("stop requested, finishing the current batch")
        self._stopping.set()

    async def ensure_group(self) -> None:
        try:
            await self._redis.xgroup_create(
                self._s.stream_key, self._s.consumer_group, id="0", mkstream=True
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def run(self) -> None:
        await self.ensure_group()
        # Entries this consumer read before a restart but did not acknowledge.
        await self._read(start_id="0")
        while not self._stopping.is_set():
            if self._batch.is_full() or self._batch.is_due():
                if not await self._flush():
                    await self._sleep(self._backoff())
                continue
            if len(self._batch) == 0:
                await self._maintenance()
            await self._read(start_id=">")
        await self._drain()

    async def _read(self, start_id: str) -> None:
        # Cap the wait so a stop request is noticed within MAX_BLOCK even with a long max_wait.
        wait = min(self._batch.time_left(), MAX_BLOCK)
        block = None if start_id == "0" else max(1, int(wait * 1000))
        response = await self._redis.xreadgroup(
            self._s.consumer_group,
            self._consumer,
            {self._s.stream_key: start_id},
            count=max(1, self._batch.room()),
            block=block,
        )
        for _stream, entries in response or []:
            for entry_id, fields in entries:
                await self._add(_text(entry_id), fields)

    async def _add(self, entry_id: str, fields: Mapping[Any, Any] | None) -> None:
        raw = (fields or {}).get(b"d") or (fields or {}).get("d")
        try:
            row = orjson.loads(raw) if raw else None
        except orjson.JSONDecodeError:
            row = None
        if not isinstance(row, dict):
            # Nothing to retry here: park it in the DLQ and move on.
            await self._to_dead_letters([entry_id], [{"raw": _text(raw or b"")}], "unparsable")
            return
        self._batch.add(entry_id, row)

    async def _flush(self) -> bool:
        """Insert the current batch. True when the batch is done with."""
        batch = self._batch
        started = time.perf_counter()
        try:
            await self._sink.insert_rows("events", batch.rows, dedup_token=batch.dedup_token())
        except ClickHouseUnavailable as exc:
            # Not the data's fault: keep the batch and retry for as long as it takes.
            self._failed_attempts += 1
            INSERT_ERRORS.labels("unavailable").inc()
            log.warning("ClickHouse unavailable (attempt %d): %s", self._failed_attempts, exc)
            return False
        except ClickHouseError as exc:
            self._failed_attempts += 1
            INSERT_ERRORS.labels("rejected").inc()
            log.error("insert rejected (attempt %d): %s", self._failed_attempts, exc)
            if self._failed_attempts < self._s.max_insert_attempts:
                return False
            await self._to_dead_letters(batch.ids, batch.rows, str(exc))
            batch.clear()
            self._failed_attempts = 0
            return True

        INSERT_SECONDS.observe(time.perf_counter() - started)
        BATCH_SIZE.observe(len(batch))
        INSERTED.inc(len(batch))
        await self._redis.xack(self._s.stream_key, self._s.consumer_group, *batch.ids)
        batch.clear()
        self._failed_attempts = 0
        return True

    async def _to_dead_letters(
        self, ids: list[str], rows: list[dict[str, Any]], reason: str
    ) -> None:
        async with self._redis.pipeline(transaction=True) as pipe:
            for entry_id, row in zip(ids, rows, strict=True):
                pipe.xadd(
                    self._s.dlq_stream_key,
                    {"id": entry_id, "d": orjson.dumps(row), "reason": reason[:500]},
                )
            pipe.xack(self._s.stream_key, self._s.consumer_group, *ids)
            await pipe.execute()
        DEAD_LETTERS.inc(len(ids))
        log.error("moved %d entries to %s: %s", len(ids), self._s.dlq_stream_key, reason)

    async def _maintenance(self) -> None:
        now = time.monotonic()
        if now - self._last_maintenance < MAINTENANCE_INTERVAL:
            return
        self._last_maintenance = now
        await self._reclaim()
        await self._trim_and_report()

    async def _reclaim(self) -> None:
        """Take over entries that another (dead) consumer read but never acked."""
        result = await self._redis.xautoclaim(
            self._s.stream_key,
            self._s.consumer_group,
            self._consumer,
            min_idle_time=self._s.claim_idle_ms,
            start_id="0-0",
            count=max(1, self._batch.room()),
        )
        entries = result[1] if result else []
        if entries:
            log.info("reclaimed %d stale entries", len(entries))
        for entry_id, fields in entries:
            await self._add(_text(entry_id), fields)

    async def _trim_and_report(self) -> None:
        """Drop acknowledged entries so XLEN means 'not yet in ClickHouse'."""
        stream, group = self._s.stream_key, self._s.consumer_group
        groups = await self._redis.xinfo_groups(stream)
        info = next((g for g in groups if _text(g["name"]) == group), None)
        if info is None:
            return
        # XPENDING is the source of truth for unacknowledged entries.
        summary = await self._redis.xpending(stream, group)
        pending = int(summary["pending"])
        oldest = summary["min"] if pending else info.get("last-delivered-id")
        if oldest is not None and _text(oldest) != "0-0":
            # "~" trims whole radix-tree nodes only (cheap). Without LIMIT, Redis caps an
            # approximate trim at 100 * stream-node-max-entries = 10k entries per call,
            # which falls behind at 5k RPS; LIMIT 0 lifts the cap.
            await self._redis.xtrim(stream, minid=_text(oldest), approximate=True, limit=0)

        STREAM_PENDING.set(pending)
        STREAM_LENGTH.set(await self._redis.xlen(stream))
        if info.get("lag") is not None:
            STREAM_LAG.set(int(info["lag"]))

    async def _drain(self) -> None:
        # On SIGTERM: try to write what is already read. If ClickHouse is down,
        # the entries stay pending in Redis and the next worker reclaims them.
        for _ in range(3):
            if len(self._batch) == 0 or await self._flush():
                break
            await asyncio.sleep(1)
        log.info("worker stopped, %d entries left pending in Redis", len(self._batch))

    def _backoff(self) -> float:
        delay = min(MAX_BACKOFF, 0.5 * 2 ** (self._failed_attempts - 1))
        return float(delay * random.uniform(0.8, 1.2))

    async def _sleep(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=seconds)


async def main() -> None:
    settings = get_settings()
    start_http_server(settings.worker_metrics_port)
    redis = Redis.from_url(settings.redis_url)
    clickhouse = ClickHouse.from_settings(settings)
    worker = StreamWorker(redis, clickhouse, settings)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # not available on Windows
            loop.add_signal_handler(sig, worker.stop)

    log.info("worker %s started", settings.worker_name)
    try:
        await worker.run()
    finally:
        await clickhouse.aclose()
        await redis.aclose()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(main())
