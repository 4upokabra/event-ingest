-- {db} is replaced by INGEST_CLICKHOUSE_DATABASE in app/migrate.py.
-- Every statement is idempotent, so migrate can run on each start.

CREATE DATABASE IF NOT EXISTS {db};

-- Raw events. ORDER BY matches the main query (one video, a time range),
-- daily partitions make TTL drop whole parts instead of rewriting them.
CREATE TABLE IF NOT EXISTS {db}.events
(
    event_id      UUID,
    event_type    LowCardinality(String),
    source        LowCardinality(String),
    video_id      String,
    user_id       String,
    ts            DateTime64(3, 'UTC'),
    received_at   DateTime64(3, 'UTC'),
    watch_seconds UInt32,
    rating        UInt8
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(ts)
ORDER BY (video_id, ts)
TTL toDateTime(ts) + INTERVAL 90 DAY
-- Remember the last 1000 insert tokens: a retried batch is not written twice.
SETTINGS non_replicated_deduplication_window = 1000;

-- Target of POST /events/direct (benchmark baseline): kept apart so that the
-- "too many parts" it causes does not break inserts into the main table.
CREATE TABLE IF NOT EXISTS {db}.events_direct AS {db}.events;

-- Hourly aggregates. SummingMergeTree adds rows with the same key together
-- during background merges, so reads still use sum() ... GROUP BY.
CREATE TABLE IF NOT EXISTS {db}.video_stats_hourly
(
    hour          DateTime('UTC'),
    video_id      String,
    views         UInt64,
    clicks        UInt64,
    rating_sum    UInt64,
    rating_cnt    UInt64,
    watch_seconds UInt64
)
ENGINE = SummingMergeTree
PARTITION BY toYYYYMM(hour)
ORDER BY (video_id, hour);

-- Runs on every insert block into events: aggregates are ready without a cron job.
CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.video_stats_hourly_mv
TO {db}.video_stats_hourly
AS
SELECT
    toStartOfHour(ts)             AS hour,
    video_id,
    countIf(event_type = 'view')  AS views,
    countIf(event_type = 'click') AS clicks,
    sumIf(rating, rating > 0)     AS rating_sum,
    countIf(rating > 0)           AS rating_cnt,
    sum(watch_seconds)            AS watch_seconds
FROM {db}.events
GROUP BY hour, video_id;
