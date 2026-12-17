"""Hot path of POST /events: one round trip to Redis per event.

Rate limit, backpressure check, deduplication and the write to the stream run
in a single Lua script, so Redis executes them atomically: there is no window
where the dedup key is set but the event is not in the stream, or the other
way round.
"""

from datetime import datetime
from enum import StrEnum

import orjson
from redis.asyncio import Redis

from app.config import Settings
from app.schemas import EventIn

# KEYS[1] rate limit counter for (source, current second)
# KEYS[2] dedup key for event_id
# KEYS[3] stream
# ARGV[1] limit per window, ARGV[2] window TTL, ARGV[3] dedup TTL,
# ARGV[4] max stream length, ARGV[5] JSON payload
INGEST_LUA = """
local hits = redis.call('INCR', KEYS[1])
if hits == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[2])
end
if hits > tonumber(ARGV[1]) then
  return 'rate_limited'
end
if redis.call('XLEN', KEYS[3]) >= tonumber(ARGV[4]) then
  return 'backpressure'
end
if not redis.call('SET', KEYS[2], '1', 'NX', 'EX', ARGV[3]) then
  return 'duplicate'
end
redis.call('XADD', KEYS[3], '*', 'd', ARGV[5])
return 'accepted'
"""


class IngestResult(StrEnum):
    ACCEPTED = "accepted"
    DUPLICATE = "duplicate"
    RATE_LIMITED = "rate_limited"
    BACKPRESSURE = "backpressure"


class Ingestor:
    def __init__(self, redis: Redis, settings: Settings) -> None:
        self._settings = settings
        self._script = redis.register_script(INGEST_LUA)

    async def ingest(self, event: EventIn, received_at: datetime) -> IngestResult:
        s = self._settings
        window = int(received_at.timestamp())
        keys = [
            f"rl:{event.source}:{window}",
            f"dedup:{event.event_id}",
            s.stream_key,
        ]
        args: list[bytes | str | int | float] = [
            s.rate_limit_per_second,
            2,  # the counter only has to outlive its own second
            s.dedup_ttl_seconds,
            s.max_stream_length,
            orjson.dumps(event.to_row(received_at)),
        ]
        result = await self._script(keys=keys, args=args)
        if isinstance(result, bytes):
            result = result.decode()
        return IngestResult(result)
