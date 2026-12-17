from datetime import UTC, datetime
from typing import Any, Protocol

import orjson
from redis.asyncio import Redis

from app.config import Settings
from app.metrics import STATS_CACHE
from app.schemas import HourlyStat, VideoStats

# sum() ... GROUP BY is still needed: SummingMergeTree collapses rows only
# during background merges, so a fresh hour may be spread across several parts.
STATS_SQL = """
SELECT
    hour,
    sum(views)         AS views,
    sum(clicks)        AS clicks,
    sum(rating_sum)    AS rating_sum,
    sum(rating_cnt)    AS rating_cnt,
    sum(watch_seconds) AS watch_seconds
FROM video_stats_hourly
WHERE video_id = {video_id:String}
  AND hour >= toStartOfHour(now()) - toIntervalHour({hours:UInt32})
GROUP BY hour
ORDER BY hour
"""


class StatsSource(Protocol):
    async def select(
        self, sql: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]: ...


def _avg(total: int, count: int) -> float | None:
    return round(total / count, 3) if count else None


def build_stats(video_id: str, hours: int, rows: list[dict[str, Any]]) -> VideoStats:
    series = [
        HourlyStat(
            # DateTime('UTC') comes back as "YYYY-MM-DD HH:MM:SS" without an offset
            hour=datetime.fromisoformat(str(r["hour"])).replace(tzinfo=UTC),
            views=int(r["views"]),
            clicks=int(r["clicks"]),
            avg_rating=_avg(int(r["rating_sum"]), int(r["rating_cnt"])),
            watch_seconds=int(r["watch_seconds"]),
        )
        for r in rows
    ]
    rating_sum = sum(int(r["rating_sum"]) for r in rows)
    rating_cnt = sum(int(r["rating_cnt"]) for r in rows)
    return VideoStats(
        video_id=video_id,
        hours=hours,
        total_views=sum(s.views for s in series),
        total_clicks=sum(s.clicks for s in series),
        avg_rating=_avg(rating_sum, rating_cnt),
        series=series,
    )


class StatsService:
    def __init__(self, redis: Redis, source: StatsSource, settings: Settings) -> None:
        self._redis = redis
        self._source = source
        self._ttl = settings.stats_cache_ttl_seconds

    async def get(self, video_id: str, hours: int) -> VideoStats:
        key = f"stats:v1:{video_id}:{hours}"
        cached = await self._redis.get(key)
        if cached:
            STATS_CACHE.labels("hit").inc()
            return VideoStats.model_validate({**orjson.loads(cached), "cached": True})

        STATS_CACHE.labels("miss").inc()
        rows = await self._source.select(STATS_SQL, {"video_id": video_id, "hours": hours})
        stats = build_stats(video_id, hours, rows)
        await self._redis.set(key, stats.model_dump_json(exclude={"cached"}), ex=self._ttl)
        return stats
