-- User-facing views. Rows produced by latency probes (key '__probe_%') are excluded everywhere.

-- "Current" 5-minute window = the one ending with the newest (in-progress) minute, i.e. it
-- covers the last 4 complete minutes plus the current one. Data-relative (not now()-relative)
-- so it also works on replayed data. velocity = count change vs the window one slide earlier.
CREATE OR REPLACE VIEW trending_hashtags AS
WITH latest AS (
    SELECT max(window_start) - interval '4 minutes' AS ws FROM hashtag_counts_5m
)
SELECT cur.window_start, cur.window_end, cur.key AS hashtag, cur.count,
       coalesce(prev.count, 0) AS prev_count,
       cur.count - coalesce(prev.count, 0) AS velocity,
       rank() OVER (ORDER BY cur.count DESC) AS rank
FROM hashtag_counts_5m cur
JOIN latest ON cur.window_start = latest.ws
LEFT JOIN hashtag_counts_5m prev
       ON prev.key = cur.key AND prev.window_start = cur.window_start - interval '1 minute'
WHERE cur.key NOT LIKE '\_\_probe\_%';

CREATE OR REPLACE VIEW top_hashtags_1m AS
SELECT window_start, window_end, key AS hashtag, count,
       rank() OVER (PARTITION BY window_start ORDER BY count DESC) AS rank
FROM hashtag_counts_1m
WHERE key NOT LIKE '\_\_probe\_%';

CREATE OR REPLACE VIEW top_domains AS
SELECT window_start, window_end, key AS domain, count,
       rank() OVER (PARTITION BY window_start ORDER BY count DESC) AS rank
FROM domain_counts_5m;

CREATE OR REPLACE VIEW top_langs AS
SELECT window_start, window_end, key AS lang, count,
       rank() OVER (PARTITION BY window_start ORDER BY count DESC) AS rank
FROM lang_counts_5m;

-- End-to-end latency per probe: first Postgres write of its own row minus producer ingest.
CREATE OR REPLACE VIEW probe_latency AS
SELECT key AS probe,
       to_timestamp(max_ingest_us / 1e6) AS ingest_ts,
       first_written_at,
       (extract(epoch FROM first_written_at) * 1e6 - max_ingest_us) / 1e3 AS latency_ms
FROM hashtag_counts_1m
WHERE key LIKE '\_\_probe\_%';
