from datetime import UTC, datetime
from typing import Any, Protocol

import orjson
from redis.asyncio import Redis

from app.config import Settings
from app.metrics import STATS_CACHE
from app.schemas import HourlyStat, VideoPage, VideoSort, VideoStats, VideoSummary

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


# ORDER BY cannot be a query parameter, so the column comes from this whitelist.
SORT_COLUMNS = {
    VideoSort.VIEWS: "views",
    VideoSort.CLICKS: "clicks",
    VideoSort.AVG_RATING: "rating_sum / nullIf(rating_cnt, 0)",
    VideoSort.WATCH_SECONDS: "watch_seconds",
}

VIDEOS_SQL = """
SELECT
    video_id,
    sum(views)         AS views,
    sum(clicks)        AS clicks,
    sum(rating_sum)    AS rating_sum,
    sum(rating_cnt)    AS rating_cnt,
    sum(watch_seconds) AS watch_seconds,
    count() OVER ()    AS total
FROM video_stats_hourly
WHERE hour >= toStartOfHour(now()) - toIntervalHour({{hours:UInt32}})
  AND startsWith(video_id, {{prefix:String}})
GROUP BY video_id
HAVING views >= {{min_views:UInt64}}
ORDER BY {order_by} {direction}, video_id
LIMIT {{limit:UInt32}} OFFSET {{offset:UInt32}}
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

    async def list_videos(
        self,
        *,
        hours: int,
        page: int,
        page_size: int,
        sort: VideoSort,
        descending: bool,
        prefix: str,
        min_views: int,
    ) -> VideoPage:
        """One page of per-video totals: pagination happens in ClickHouse,
        and the total count comes from the same query (count() OVER ())."""
        key = f"videos:v1:{hours}:{page}:{page_size}:{sort}:{descending}:{prefix}:{min_views}"
        cached = await self._redis.get(key)
        if cached:
            STATS_CACHE.labels("hit").inc()
            return VideoPage.model_validate_json(cached)

        STATS_CACHE.labels("miss").inc()
        sql = VIDEOS_SQL.format(
            order_by=SORT_COLUMNS[sort], direction="DESC" if descending else "ASC"
        )
        params = {
            "hours": hours,
            "prefix": prefix,
            "min_views": min_views,
            "limit": page_size,
            "offset": (page - 1) * page_size,
        }
        rows = await self._source.select(sql, params)
        result = VideoPage(
            items=[
                VideoSummary(
                    video_id=r["video_id"],
                    views=int(r["views"]),
                    clicks=int(r["clicks"]),
                    avg_rating=_avg(int(r["rating_sum"]), int(r["rating_cnt"])),
                    watch_seconds=int(r["watch_seconds"]),
                )
                for r in rows
            ],
            page=page,
            page_size=page_size,
            total=int(rows[0]["total"]) if rows else 0,
            hours=hours,
        )
        await self._redis.set(key, result.model_dump_json(), ex=self._ttl)
        return result
