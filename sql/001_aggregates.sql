-- Windowed aggregate tables. One row per (window, key); written ONLY by idempotent upserts
-- (count = EXCLUDED.count), so re-executing a Spark micro-batch can never add to a count.
-- first_written_at is set once on INSERT (latency measurement); updated_at on every upsert.
-- max_ingest_us = newest producer ingest timestamp among the events counted in the row.

CREATE TABLE IF NOT EXISTS hashtag_counts_1m (
    window_start     timestamptz NOT NULL,
    window_end       timestamptz NOT NULL,
    key              text        NOT NULL,
    count            bigint      NOT NULL CHECK (count > 0),
    max_ingest_us    bigint      NOT NULL,
    first_written_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at       timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (window_start, window_end, key)
);

CREATE TABLE IF NOT EXISTS hashtag_counts_5m (LIKE hashtag_counts_1m INCLUDING ALL);
CREATE TABLE IF NOT EXISTS domain_counts_5m  (LIKE hashtag_counts_1m INCLUDING ALL);
CREATE TABLE IF NOT EXISTS lang_counts_5m    (LIKE hashtag_counts_1m INCLUDING ALL);

-- Supports "top-N in the latest window" without scanning older windows.
CREATE INDEX IF NOT EXISTS hashtag_counts_1m_recent ON hashtag_counts_1m (window_start DESC, count DESC);
CREATE INDEX IF NOT EXISTS hashtag_counts_5m_recent ON hashtag_counts_5m (window_start DESC, count DESC);
CREATE INDEX IF NOT EXISTS domain_counts_5m_recent  ON domain_counts_5m  (window_start DESC, count DESC);
CREATE INDEX IF NOT EXISTS lang_counts_5m_recent    ON lang_counts_5m    (window_start DESC, count DESC);
