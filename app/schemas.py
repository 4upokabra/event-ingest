from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Events older than this or from the future are rejected: they would create
# odd partitions in ClickHouse and usually mean a broken client clock.
MAX_EVENT_AGE = timedelta(days=7)
MAX_CLOCK_SKEW = timedelta(minutes=5)


class EventType(StrEnum):
    VIEW = "view"  # postback from a video partner
    CLICK = "click"  # tracking click


class EventIn(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: UUID
    event_type: EventType
    source: str = Field(min_length=1, max_length=64, pattern=r"^[a-z0-9_\-]+$")
    video_id: str = Field(min_length=1, max_length=64)
    user_id: str | None = Field(default=None, max_length=64)
    ts: datetime | None = None
    watch_seconds: int = Field(default=0, ge=0, le=24 * 3600)
    rating: int | None = Field(default=None, ge=1, le=5)

    @field_validator("ts")
    @classmethod
    def ts_in_range(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        now = datetime.now(UTC)
        if value < now - MAX_EVENT_AGE or value > now + MAX_CLOCK_SKEW:
            raise ValueError("ts is outside the accepted window (-7 days .. +5 minutes)")
        return value.astimezone(UTC)

    def to_row(self, received_at: datetime) -> dict[str, Any]:
        """Shape of one row in the ClickHouse `events` table."""
        ts = self.ts or received_at
        return {
            "event_id": str(self.event_id),
            "event_type": self.event_type.value,
            "source": self.source,
            "video_id": self.video_id,
            "user_id": self.user_id or "",
            "ts": ts.isoformat(timespec="milliseconds"),
            "received_at": received_at.isoformat(timespec="milliseconds"),
            "watch_seconds": self.watch_seconds,
            "rating": self.rating or 0,
        }


class IngestResponse(BaseModel):
    status: Literal["accepted", "duplicate"]
    event_id: UUID


class HourlyStat(BaseModel):
    hour: datetime
    views: int
    clicks: int
    avg_rating: float | None
    watch_seconds: int


class VideoSort(StrEnum):
    VIEWS = "views"
    CLICKS = "clicks"
    AVG_RATING = "avg_rating"
    WATCH_SECONDS = "watch_seconds"


class VideoSummary(BaseModel):
    video_id: str
    views: int
    clicks: int
    avg_rating: float | None
    watch_seconds: int


class VideoPage(BaseModel):
    items: list[VideoSummary]
    page: int
    page_size: int
    total: int
    hours: int


class VideoStats(BaseModel):
    video_id: str
    hours: int
    total_views: int
    total_clicks: int
    avg_rating: float | None
    series: list[HourlyStat]
    cached: bool = False
