# Resume bullets

Every number here appears in [RESULTS.md](../RESULTS.md); `scripts/check_bullets.py` checks that automatically.

- Built a real-time trending-topics pipeline for Bluesky (Kafka KRaft, Spark Structured Streaming, Postgres, Grafana; one `docker compose up`). It ingests the live Jetstream firehose (346.2 events/s live over 30 min) and computes 1-minute tumbling and 5-minute sliding-window aggregates of hashtags, link domains and languages.
- Delivered effectively-exactly-once aggregates through Kafka offsets, Spark checkpoints, event-ID dedup within a 2-minute watermark, and idempotent Postgres upserts. Verified against a batch oracle: 0 double-counted rows across 26,505 rows with injected duplicate and late events, while a negative control caught 12,675.
- Chaos-tested 20 faults (kill -9 of Spark and the producer, Kafka and Postgres restarts). Worst-case recovery was 13.68 s, with oracle-exact results after 20/20 trials. The tests exposed and fixed a lost-update bug caused by concurrent streaming queries sharing one database connection.
- Measured end-to-end latency with in-band probes: p95 671.4 ms and p99 978.5 ms over 8,944 probes. Halved shuffle partitions after benchmarking, cutting Spark CPU from 254.6% to 175.1% with unchanged p95.
