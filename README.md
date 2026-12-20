# Real-Time Trending Topics: Bluesky

A streaming pipeline that ingests the live [Bluesky Jetstream](https://github.com/bluesky-social/jetstream) firehose into **Kafka**, aggregates trending **hashtags, link domains and languages** with **Spark Structured Streaming** (event-time windows, watermarks, event-ID dedup), and serves them from **Postgres** (with a Grafana dashboard). It is effectively exactly-once through checkpointed offsets and idempotent upserts.

New here? [docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md) walks through the code stage by stage, from ingestion to dashboard.

Every number in this README was measured on this repo with the commands shown; see [RESULTS.md](RESULTS.md) for the claim-by-claim table, method, date and hardware.

## Measured results

| Claim | Measured (details and method: [RESULTS.md](RESULTS.md)) |
|---|---|
| Live ingest | **346.2 events/s** live average over 30 min (all collections). The 1K+ events/s target was **not** met, because the live firehose delivered ~350–390 events/s. Replay is not counted as throughput. |
| Late and duplicate events | **0 mismatched, 0 double-counted** across 26,505 rows vs. an oracle, with 3,200 injected duplicates and late events. A negative control (dedup off) catches 12,675 double-counted rows. |
| Exactly-once + recovery | 20 faults (kill -9 Spark/producer, restart Kafka/Postgres): **worst recovery 13.68 s**, oracle match after 20/20 trials, 66,824 final rows with 0 mismatched. |
| End-to-end latency | **p50 337 ms, p95 671 ms, p99 979 ms** (8,944 probes, 30 min live) |
| One command | `docker compose up`, all services healthy in 17.1–18.7 s |

## Architecture

```mermaid
flowchart LR
    JS[(Bluesky Jetstream<br/>wss, 4 public instances)] -->|websocket + cursor| P[producer<br/>Python asyncio]
    P -->|key = event_id<br/>header ingest_ts_us<br/>idempotent, lz4| K[(Kafka 4.3 KRaft<br/>jetstream.events x6)]
    P -->|malformed / oversize| DLQ[(jetstream.dlq)]
    P -. cursor file .-> V1[(volume)]
    K --> S[Spark 4.3 Structured Streaming<br/>local mode, 2 queries]
    S -. offsets + RocksDB state .-> V2[(checkpoint volume)]
    S -->|foreachBatch<br/>INSERT ... ON CONFLICT<br/>DO UPDATE SET count = EXCLUDED.count| PG[(Postgres 17)]
    S -->|StreamingQueryListener| PG
    PG --> G[Grafana]
```

Inside the Spark job, both queries share one parse path:

```
Kafka -> from_json (explicit schema) -> watermark(event_time = time_us, 2 min)
      -> dropDuplicatesWithinWatermark(event_id) -> created posts -> Arrow UDF extract
      -> hashtags_1m : window(1 min)               by hashtag        -> hashtag_counts_1m
      -> sliding_5m  : window(5 min, slide 1 min)  by hashtag|domain|lang -> *_counts_5m
```

| Service | What it does |
|---|---|
| `producer` | Jetstream websocket → Kafka. Reconnects with backoff across 4 instances, keeps a delivery-safe cursor, rewinds 5 s on resume, sends malformed/oversize frames to the DLQ, emits latency probes every 200 ms. |
| `kafka` + `kafka-init` | Single KRaft broker. Topic `jetstream.events` (6 partitions, 24 h / 1 GiB-per-partition retention, LogAppendTime) and `jetstream.dlq`. |
| `spark` | PySpark driver in `local[*]`, Kafka connector jars baked into the image, RocksDB state store with changelog checkpointing, checkpoints on a named volume. |
| `postgres` + `migrate` | Aggregate tables, `stream_progress` metrics, views (`trending_hashtags`, `top_domains`, `top_langs`, `probe_latency`). Migrations are idempotent and run on every start. |
| `grafana` | Provisioned dashboard: trending tags, domains, languages, throughput, latency percentiles, batch duration, late drops. |

## Quick start

Requirements: Docker with Compose v2 (tested with OrbStack on Apple Silicon) and [uv](https://docs.astral.sh/uv/) for the test and benchmark tooling.

```bash
docker compose up -d        # or: make up  (builds, waits until every service is healthy)
open http://localhost:3000  # opens the "Bluesky trending topics" dashboard (anonymous viewer)
make psql                   # then: SELECT * FROM trending_hashtags LIMIT 10;
```

On a laptop, sleep pauses the Docker VM. When the machine wakes, Spark notices the missed heartbeats, exits and is restarted automatically, and the producer backfills the gap from its saved Jetstream cursor. This was observed after about 64 minutes of sleep, with 0 late rows dropped.

From empty volumes, `make up` reached all-healthy in 17.1–18.7 s (3 runs, images cached; the first build downloads images and jars and takes longer). Rows appear in Postgres within seconds.

| Command | What it does |
|---|---|
| `make test` | ruff, mypy (strict), 79 unit tests: parsing edge cases, event IDs, cursor tracker, producer DLQ paths, oracle |
| `make test-correctness` | Isolated stack: recorded slice + injected duplicates and late events vs. a batch oracle, plus a negative control |
| `make chaos` | Isolated stack: 20 faults while data flows; recovery time and oracle match per trial |
| `make bench` | 10-minute **live** benchmark: probe latency percentiles, throughput, lag, CPU |
| `make spot-check` | Recount top-N of a closed window per table from raw Kafka with independent logic |
| `make record` / `make fault-ingest` / `make lateness` | Recorder, producer fault test, lateness analysis |

`make test-correctness` and `make chaos` need a recording in `data/recordings/` (e.g. `make record SECONDS=1500 OUT=data/recordings/phase2.jsonl.zst`). Recordings contain public user content and are never committed.

## Why these design choices

The full log with alternatives is in [docs/DECISIONS.md](docs/DECISIONS.md). Highlights:

- **Event ID = `sha256(did|collection|rkey|rev|operation)`** (D-004). `time_us` differs between Jetstream instances, so it cannot identify an event. For identity/account events, the first version used the firehose `seq`. A producer fault test caught 1,157 lost events on failover: `seq` is relay-specific (0/701 matches across instances), so the ID now uses the payload without `seq`.
- **Event time = Jetstream `time_us`; watermark = 2 min, chosen from measured lateness** (D-012). Jetstream order had 0 late events out of 75,466. Kafka arrival order reached 31.5 s late during outage catch-up (partition skew), so the initial 30 s guess was unsafe.
- **Update output mode + full-count overwrite upserts** (D-011). Output is not delayed by window + watermark, as it would be in append mode, and replaying a batch rewrites identical values.
- **One Postgres connection per streaming query** (D-019). The chaos test found that a shared connection lets one query's batch become a savepoint inside the other's transaction, so a Postgres restart could roll back rows whose offsets Spark had already committed.
- **Latency probes** (D-010). In update mode a row cannot be attributed to individual events, so the producer injects a uniquely-tagged post every 200 ms. Its row's first write time minus its ingest time is an exact per-event end-to-end latency over the full path.
- **Spark local mode in one container** (D-002). At hundreds of events/s one JVM is plenty, and one process to restart keeps recovery fast. Two queries share the JVM (D-014).
- **Normalization rules** are documented and tested (D-007..D-009): NFKC + casefold for tags (ZWJ kept), eTLD+1 via a bundled PSL for domains (punycode decoded, ICANN suffixes only), primary BCP-47 subtag for languages (`und` if missing).

## Guarantees and limits (exactly what "exactly-once" means here)

**Guaranteed:** for every (window, key), the final Postgres count equals the number of **distinct event_ids**, among events not dropped as late, whose `time_us` falls in that window. This holds across crashes of Spark, Kafka, Postgres and the producer (verified by `make chaos`). It rests on:

1. a replayable source (Kafka);
2. Spark's offset log, written before each batch, plus checkpointed state;
3. a sink that overwrites with the full running count inside one transaction per batch;
4. dedup by event_id within the watermark, which removes producer rewinds, retries and cross-instance duplicates.

**Not guaranteed / limits:**

- **Not transactional end to end.** After a crash, Postgres can briefly show the last committed batch's value until the re-executed batch rewrites it. It never shows a larger, double-counted value.
- **Late data beyond the 2-minute watermark is dropped by design**, and counted in `stream_progress.late_rows_dropped`. A producer outage long enough to need more than ~2 min of catch-up could drop some backfilled events at a partition boundary (D-012). In practice the measured late drops have been 0, including a 7-minute outage.
- **Duplicates whose event time differs by more than the watermark** from the first copy are not deduplicated. Measured cross-instance `time_us` differences are around 50–120 ms.
- **Single broker, RF=1, one Spark driver:** local-only deployment, not HA.
- **Throughput is whatever the live firehose delivers** (see RESULTS.md). The 1K+ events/s target was not claimed: live Jetstream measured around 390 events/s at the times tested, and per the project decision (D-001) replayed traffic is not presented as live throughput.
- **Hashtag normalization is locale-independent** (`İ` → `i̇`), and a post in several languages counts once per language.

## Sample queries (real output)

Captured from the live stack at 2026-12-20 04:22 UTC (the content is the raw public firehose; trending tags are unfiltered and are often NSFW).

```sql
SELECT hashtag, count, prev_count, velocity, rank FROM trending_hashtags ORDER BY rank LIMIT 5;
```
```
   hashtag    | count | prev_count | velocity | rank
--------------+-------+------------+----------+------
 aewworldsend |   136 |        159 |      -23 |    1
 kickban      |    56 |         74 |      -18 |    2
 nsfw         |    56 |         63 |       -7 |    2
 tiedyez      |    49 |         65 |      -16 |    4
 boobs        |    46 |         50 |       -4 |    5
```

```sql
SELECT domain, count, rank FROM top_domains
WHERE window_start = (SELECT max(window_start) - interval '4 minutes' FROM domain_counts_5m)
ORDER BY rank LIMIT 5;
```
```
   domain    | count | rank
-------------+-------+------
 klipy.com   |   171 |    1
 youtube.com |    92 |    2
 kick.com    |    72 |    3
 youtu.be    |    57 |    4
 bsky.app    |    40 |    5
```

```sql
SELECT lang, count, rank FROM top_langs
WHERE window_start = (SELECT max(window_start) - interval '4 minutes' FROM lang_counts_5m)
ORDER BY rank LIMIT 5;
```
```
 lang | count | rank
------+-------+------
 en   |  5505 |    1
 ja   |  1421 |    2
 und  |   861 |    3
 pt   |   180 |    4
 ko   |   151 |    5
```

```sql
-- live end-to-end latency over the last 10 minutes
SELECT round(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms)) AS p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)) AS p95_ms, count(*) AS probes
FROM probe_latency WHERE ingest_ts > now() - interval '10 minutes';
```
```
 p50_ms | p95_ms | probes
--------+--------+--------
    325 |    510 |   2978
```

`top_domains`, `top_langs` and `top_hashtags_1m` rank keys within *every* window, so filter on `window_start`. `trending_hashtags` already selects the current 5-minute window and computes velocity against the window one minute earlier.

## Repository layout

```
ingest/      producer, cursor tracking, event IDs, recorder, replayer, Jetstream replay server
streaming/   Spark job, parsing/normalization, idempotent sink, progress metrics
sql/         idempotent migrations: aggregate tables, metrics, views
docker/      Spark and ingest images
grafana/     provisioned datasource and dashboard
scripts/     benchmark, chaos, spot check, lateness analysis, producer fault test, topic init
tests/       unit tests, correctness oracle + runner, chaos env
docs/        SPEC.md (measurable criteria), DECISIONS.md, PROGRESS.md, results/
```
