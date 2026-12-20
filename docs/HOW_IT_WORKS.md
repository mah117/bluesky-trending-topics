# How it works: a guided tour, from ingestion to dashboard

This is a learning guide to the whole repository. It follows one Bluesky post through every data engineering stage, in the order data flows:

```
 1. Source        2. Ingestion       3. Message bus     4. Stream processing     5. Storage & serving     6. Dashboard
 Jetstream  --->  producer      ---> Kafka         ---> Spark Structured    ---> Postgres           ---> Grafana
 (websocket)      (Python)           (KRaft)            Streaming (PySpark)      (tables + views)
                                                                         7. Orchestration: Docker Compose + Makefile
                                                                         8. Quality: tests, oracle, chaos, benchmarks
                                                                         9. Observability: JSON logs + metrics table
```

For each stage you get: **what problem it solves**, **how this repo solves it**, **which files to read**, and **commands to try**. Design trade-offs are argued in full in [DECISIONS.md](DECISIONS.md) (referenced as D-xxx). Measured numbers are in [RESULTS.md](../RESULTS.md).

> Tip: start the stack with `make up` and keep it running while you read, so you can try the commands as you go.

---

## Directory map

| Path | Stage | What's in it |
|---|---|---|
| `ingest/event.py` | 2 | `event_id()`: the stable identity of an event; `make_probe()`: latency probes |
| `ingest/producer.py` | 2 | The Jetstream → Kafka producer (the main ingestion service) |
| `ingest/cursor.py` | 2 | Tracks which events Kafka has acknowledged, to know where to resume |
| `ingest/config.py` | 2 | Producer settings from environment variables |
| `ingest/logutil.py` | 9 | JSON-lines logging used by every Python process |
| `ingest/recording.py` | 8 | File format for recorded traffic (zstd, `ingest_us<TAB>raw json` per line) |
| `ingest/recorder.py` | 8 | Records live Jetstream to a file (test input) |
| `ingest/replayer.py` | 8 | Replays a recording straight into Kafka |
| `ingest/replay_server.py` | 8 | A fake Jetstream websocket that serves a recording (for chaos tests) |
| `scripts/create_topics.sh` | 3 | Creates the Kafka topics (run by the `kafka-init` container) |
| `streaming/job.py` | 4 | The Spark job: read Kafka → watermark → dedup → window counts → write |
| `streaming/parsing.py` | 4 | Pure functions that extract and normalize hashtags, domains and languages |
| `streaming/sink.py` | 5 | Writes each micro-batch to Postgres with idempotent upserts |
| `streaming/metrics.py` | 9 | Listener that records every micro-batch's stats in Postgres |
| `streaming/config.py` | 4 | Spark job settings from environment variables |
| `sql/001_aggregates.sql` | 5 | Aggregate tables (one row per window + key) |
| `sql/002_metrics.sql` | 9 | `stream_progress` metrics table |
| `sql/003_views.sql` | 5 | Query-friendly views: trending, top domains/languages, probe latency |
| `grafana/` | 6 | Provisioned Postgres datasource and the dashboard JSON |
| `docker-compose.yml` | 7 | The whole stack: Kafka, Postgres, producer, Spark, Grafana, plus one-shot init jobs |
| `docker/*.Dockerfile` | 7 | Images for the producer and for Spark |
| `Makefile`, `.env.example`, `pyproject.toml`, `uv.lock` | 7 | Commands, configuration, pinned dependencies |
| `tests/unit/` | 8 | Fast tests: parsing edge cases, event IDs, cursor, producer DLQ paths, oracle |
| `tests/correctness/` | 8 | End-to-end correctness test against an independent "oracle" |
| `scripts/chaos.py` | 8 | Crash/restart every component and check results stay exact |
| `scripts/bench.py` | 8 | Live latency/throughput/CPU benchmark |
| `scripts/ingest_fault_test.py` | 8 | Producer fault test vs. an independent recorder |
| `scripts/lateness_analysis.py` | 4/8 | Measures how out of order events arrive (picks the watermark) |
| `scripts/spot_check.py` | 8 | Recounts a window from raw Kafka with simple independent rules |
| `scripts/check_bullets.py` | 8 | Ensures resume numbers exist in RESULTS.md |
| `.github/workflows/ci.yml` | 8 | CI: lint, typecheck, unit tests, correctness test |
| `docs/` | | SPEC (what "done" means), DECISIONS (why), PROGRESS (log), results (raw measurements) |

---

## Stage 1: Source (Bluesky Jetstream)

**Problem:** get a real-time feed of everything happening on Bluesky.

**What Jetstream is:** a public websocket that streams every event on the network as JSON: new posts, likes, reposts, follows, profile/identity changes. About 350–390 events/s when measured here. A post looks like this (trimmed):

```jsonc
{
  "did": "did:plc:abc123",                // the author's permanent ID
  "time_us": 1797740516903530,             // when Jetstream saw it (microseconds)
  "kind": "commit",                        // commit | identity | account
  "commit": {
    "collection": "app.bsky.feed.post",    // a post (vs. ...feed.like, graph.follow, ...)
    "operation": "create",                 // create | update | delete
    "rkey": "3lxyz...", "rev": "3lxyz...", // record key + revision
    "record": {
      "text": "Watching the match #WorldCup",
      "langs": ["en"],
      "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": "WorldCup"}]}],
      "embed": {"$type": "app.bsky.embed.external", "external": {"uri": "https://www.bbc.co.uk/sport"}}
    }
  }
}
```

**Key concept, the cursor:** you can connect with `?cursor=<time_us>` and Jetstream replays from that point (it retains recent history). This is what makes crash recovery possible: remember the last `time_us` you safely stored, and resume from there.

**Gotchas found by measuring** (see `docs/results/phase3_lateness.json`, D-004):
- There are 4 public instances (us-east/us-west × 2). Each stamps its own `time_us`, so the *same* event has different `time_us` values on different instances.
- `seq` on identity events also differs per instance.

**Try it:** `make record SECONDS=30 OUT=data/recordings/try.jsonl.zst`, then
`zstdcat data/recordings/try.jsonl.zst | head -3`.

---

## Stage 2: Ingestion (the producer)

**Problem:** move events from a flaky websocket into a durable log **without losing any**, even when the network drops or the process is killed.

**File:** `ingest/producer.py` (class `JetstreamProducer`). It runs three async loops:

| Loop | Job |
|---|---|
| `ws_loop` | Connects to Jetstream; on any error waits with exponential backoff + jitter, switches to the next instance, and resumes from the cursor |
| `housekeeping_loop` | Every 100 ms: serves Kafka delivery callbacks, touches the healthcheck file, saves the cursor every 1 s, logs stats every 10 s |
| `probe_loop` | Every 200 ms sends a fake post with a unique hashtag, used to measure latency (Stage 9) |

### 2.1 Event identity: the foundation of dedup
`ingest/event.py::event_id()` hashes the fields that *identify* an event, never the ones that vary by delivery:
- commit → `sha256(did | collection | rkey | rev | operation)`;
- identity/account → `sha256(did | kind | payload without seq)`.

The same post arriving twice (retry, rewind, two instances) gets the **same ID**, which Spark later uses to drop the copy. The ID is also the Kafka message key.

### 2.2 At-least-once delivery with a safe cursor
`ingest/cursor.py::CursorTracker` solves a subtle problem. Kafka acknowledges messages asynchronously and not necessarily in order. If you saved "the last event I sent" and then crashed, events still in flight would be lost.

So each event is `register`ed when sent and `ack`ed when Kafka confirms it. The **safe cursor** only advances over a *contiguous* run of acknowledged events. On restart the producer resumes from the safe cursor **minus 5 seconds** (rewind), so nothing is skipped. The cost is some duplicates, which is fine because Stage 4 removes them.

This is the classic pattern: **at-least-once delivery + idempotent/deduplicated processing = effectively exactly once.**

### 2.3 Never silently drop: the dead-letter queue (DLQ)
`handle_frame()` validates every frame:
- **Not JSON, or missing fields:** goes to the `jetstream.dlq` topic (truncated to 64 KiB, with the error in a header) and is counted.
- **Bigger than Kafka's 4 MiB limit:** a small summary goes to the DLQ and is counted (D-015; a real 1 MB+ frame once crash-looped the producer).
- **Kafka delivery failure:** requeued, never dropped.

### 2.4 Other production habits worth copying
- **Kafka producer settings** (`ingest/config.py::kafka_conf`): `enable.idempotence` (no duplicates from producer retries), `acks=all`, lz4 compression, `linger.ms=20` (small batching for throughput).
- **Backpressure:** if the local queue is full, `_produce` waits for callbacks instead of crashing (`BufferError`).
- **Graceful shutdown:** SIGTERM → stop loops → flush Kafka → save cursor.
- **Healthcheck:** a heartbeat file the container checks (`docker-compose.yml`, producer `healthcheck`).
- **Structured stats log** every 10 s: `eps`, `delivered`, `dlq`, `reconnects`, `source_lag_ms`...

**Try it:**
```bash
docker compose logs producer | grep '"msg":"stats"' | tail -3   # live counters
docker compose restart producer && docker compose logs producer | grep -E 'starting|connected' | tail -2
# -> "resume_cursor": ... and "connected ...?cursor=..." (resumed, not restarted from scratch)
```

**Verified by:** `make fault-ingest` (`scripts/ingest_fault_test.py`). An independent recorder captures the same live stream while the producer is `kill -9`'d, network-partitioned and restarted. Result: 0 of 52,821 events missing.

---

## Stage 3: Message bus (Kafka)

**Problem:** decouple ingestion from processing. If Spark is down or slow, events must wait safely and be re-readable.

**Setup** (`docker-compose.yml` → `kafka`, `scripts/create_topics.sh`):
- **Kafka 4.3 in KRaft mode:** no ZooKeeper; one container is both broker and controller.
- **`jetstream.events`:**
  - 6 partitions;
  - keyed by `event_id`, so all copies of an event land in the same partition;
  - retention 24 h or 1 GiB per partition;
  - `LogAppendTime` timestamps;
  - max message 4 MiB + overhead.
- **`jetstream.dlq`:** 1 partition, 7-day retention.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`: topics are created explicitly by the one-shot `kafka-init` container, idempotently (`--if-not-exists`).
- **Two listeners:** `kafka:9092` inside Docker, `localhost:9094` from your laptop.

**Why Kafka is the key to exactly-once:** it is a *replayable* log. Spark records which offsets it has processed. After a crash it re-reads from there, which is only possible because Kafka still has the data.

**Try it:**
```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic jetstream.events
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic jetstream.events --max-messages 1 --property print.key=true --property print.headers=true
```

---

## Stage 4: Stream processing (Spark Structured Streaming)

**Problem:** continuously turn raw events into "how many posts used #X in each time window", correctly, even with duplicates, out-of-order events and crashes.

**File:** `streaming/job.py`. Read it top to bottom, in this order:

### 4.1 Read and parse: `read_events()`
- `spark.readStream.format("kafka")`: an unbounded table of Kafka records. `startingOffsets=earliest` applies only on the very first start; afterwards the checkpoint decides.
- `from_json(value, ENVELOPE)` with an **explicit schema**: never infer schemas in streaming.
- The producer's `ingest_ts_us` Kafka header is kept for latency measurement.
- Bad rows are **counted** via `observe(...)` (shows up as `parse_failures` in metrics), then filtered.

### 4.2 Event time and the watermark
- **Event time** = Jetstream's `time_us` (when it happened), not when we processed it. Windows are based on event time, so a restart or backlog doesn't distort counts.
- `withWatermark("event_time", "2 minutes")` tells Spark: "events can arrive up to 2 minutes late; after that, consider a window final, free its state, and drop anything later." It is the knob that trades completeness against memory and finality.
- **Why 2 minutes:** it was *measured*, not guessed. `make lateness` showed that after a producer outage, events reach Kafka up to 31.5 s out of order (partitions catch up at different speeds), so the original 30 s guess was unsafe (D-012).

### 4.3 Dedup: `dropDuplicatesWithinWatermark(["event_id"])`
Spark remembers each `event_id` it has seen for as long as the watermark allows and drops repeats. Combined with Stage 2's stable IDs, this removes:
- producer rewinds;
- cross-instance duplicates.

The memory of seen IDs lives in the **state store**: RocksDB, checkpointed to disk.

### 4.4 Extract and normalize: `posts()` + `streaming/parsing.py`
- Keep only `kind=commit`, `collection=app.bsky.feed.post`, `operation=create`.
- `extract_udf` (an Arrow-based Python UDF) calls `parsing.extract(record)`, which returns deduplicated hashtags, link domains and languages for the post:
  - **Hashtags** (D-007): from tag facets + the `tags` field; NFKC Unicode normalization + casefold, `#` stripped, invisible junk removed (emoji joiners kept).
  - **Domains** (D-008): from link facets + link embeds; reduced to the *registrable* domain with the Public Suffix List (`news.bbc.co.uk` → `bbc.co.uk`); IP addresses rejected; punycode decoded.
  - **Languages** (D-009): primary subtag lowercased (`en-US` → `en`); missing → `und`.
- These are pure functions with 64 test cases in `tests/unit/test_parsing.py`. Read that file to see every edge case (Turkish dotted İ, full-width ＃, `co.uk`, garbage input).

### 4.5 Windowed aggregation: `start()`
There are two streaming queries in one Spark session:

| Query | Window | Keys | Output tables |
|---|---|---|---|
| `hashtags_1m` | tumbling 1 min: `window(event_time, "1 minute")` | hashtag | `hashtag_counts_1m` |
| `sliding_5m` | sliding 5 min every 1 min: `window(event_time, "5 minutes", "1 minute")` | hashtag / domain / lang | `hashtag_counts_5m`, `domain_counts_5m`, `lang_counts_5m` |

A sliding window means each post counts in 5 overlapping windows. That's what gives a smooth "last 5 minutes" view that updates every minute. `explode` turns one post with 3 hashtags into 3 rows before counting.

### 4.6 Output mode + foreachBatch
- **`outputMode("update")`:** each micro-batch emits only the windows whose counts changed, with their *full current count*. Append mode would wait until the watermark closes a window (2+ minutes of delay).
- **`foreachBatch(write_1m / write_5m)`:** gives you each micro-batch as a normal DataFrame, so you can write it anywhere. Here it goes to Postgres via `streaming/sink.py` (Stage 5).
- **`checkpointLocation`:** Spark writes offsets *before* processing a batch and commits after. After a crash it re-runs the last uncommitted batch. That is safe only because the sink is idempotent.
- **`trigger(processingTime="0 seconds")`:** start the next batch as soon as the last one finishes, for the lowest latency. A 1 s trigger uses ~63% less CPU for ~0.45 s more p95 latency (D-020).

### 4.7 Exactly-once, in one paragraph (D-011)
Kafka is replayable, and Spark checkpoints offsets and state. The sink *overwrites* each row with the full count (`count = EXCLUDED.count`), so writing the same batch twice produces the same row. Duplicates in the input are removed by event_id. Therefore: **each final count equals the number of distinct events in that window**, regardless of crashes. "Effectively exactly-once" = at-least-once execution + idempotent results.

**Try it:** open the Spark UI at http://localhost:4040 → *Structured Streaming* tab (input rate, batch duration, state size per query).

---

## Stage 5: Storage and serving (Postgres)

**Problem:** store results so that dashboards and SQL users can query them, with writes that are safe to repeat.

### 5.1 Schema: `sql/001_aggregates.sql`
Each table has one row per `(window_start, window_end, key)` (the primary key) with columns:
- `count`;
- `max_ingest_us`: newest producer timestamp among the counted events;
- `first_written_at`: set once, on insert;
- `updated_at`: set on every upsert.

The indexes on `(window_start DESC, count DESC)` make "top N in the latest window" fast.

### 5.2 The idempotent upsert: `streaming/sink.py`
```sql
INSERT INTO hashtag_counts_5m (window_start, window_end, key, count, max_ingest_us) VALUES (...)
ON CONFLICT (window_start, window_end, key) DO UPDATE SET count = EXCLUDED.count, ...
```
`count = EXCLUDED.count` (overwrite), **not** `count = count + EXCLUDED.count` (add). That one choice is what makes replays harmless.

`PostgresSink`:
- writes a whole batch in **one transaction**;
- retries connection errors with backoff for up to 120 s (e.g. while Postgres restarts);
- uses **one connection per query**.

That last point is a real bug the chaos test found (D-019). Spark runs both queries' writes concurrently. On a shared connection, one batch became nested inside the other's transaction, and a Postgres restart could then roll back rows whose offsets Spark had already committed.

### 5.3 Views: `sql/003_views.sql`
- `trending_hashtags`: the current 5-min window, with **velocity** = count change vs. the window one minute earlier. "Current" is defined from the data (newest window − 4 min), so it also works on replayed data.
- `top_hashtags_1m`, `top_domains`, `top_langs`: ranked per window. Filter on `window_start` yourself.
- `probe_latency`: end-to-end latency per probe (Stage 9).

Migrations are idempotent (`IF NOT EXISTS`, `CREATE OR REPLACE`) and re-applied by the one-shot `migrate` container on every start.

**Try it:** `make psql`, then
```sql
SELECT hashtag, count, velocity FROM trending_hashtags ORDER BY rank LIMIT 10;
SELECT window_start, key, count FROM hashtag_counts_1m WHERE key = 'nowplaying' ORDER BY window_start DESC LIMIT 5;
```
Run the second query twice a few seconds apart. The newest window's count grows as Spark *updates* the row in place.

---

## Stage 6: Dashboard (Grafana)

**Problem:** make it visible.

- `grafana/provisioning/datasources/postgres.yml`: Grafana connects to Postgres automatically (no clicking).
- `grafana/provisioning/dashboards/dashboards.yml` + `grafana/dashboards/bsky-trends.json`: the dashboard is loaded from a file ("dashboards as code") and set as the home page (`GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH`).
- **Panels** (each one is just a SQL query against the views/tables; click a panel → *Edit* to see it):
  1. Trending hashtags table (current 5-min window, velocity)
  2. Top link domains (bar gauge)
  3. Languages (pie)
  4. Throughput: rows/s Spark reads from Kafka (from `stream_progress`)
  5. End-to-end latency (from `probe_latency`)
  6. Micro-batch duration
  7. Late rows dropped / parse failures

**Try it:** http://localhost:3000 (anonymous viewer). To edit, log in as `admin` / `admin`.

---

## Stage 7: Orchestration (Docker Compose, Makefile, config)

**Problem:** run 5 services plus setup steps in the right order with one command.

`docker-compose.yml`, read top to bottom:
- **Start order via healthchecks:** `kafka` healthy → `kafka-init` creates topics → `producer` + `spark` start; `postgres` healthy → `migrate` applies SQL → `spark` + `grafana` start. `depends_on: {condition: service_completed_successfully}` is how one-shot setup jobs gate the services.
- **`restart: unless-stopped`:** crash recovery. If Spark exits, Docker restarts it and it resumes from its checkpoint. The chaos test measures exactly this.
- **Named volumes:**
  - `kafka-data`;
  - `pg-data`;
  - `spark-checkpoints` (offsets + state; deleting it = reprocess from scratch);
  - `producer-state` (cursor).
- **Memory limits** on every service, and ports parameterized by env vars so isolated test stacks can run side by side (`tests/correctness/test.env`, `tests/chaos/chaos.env`).
- **Images** (`docker/`):
  - **Spark:** Python 3.12 + Java 21 + PySpark, with the Kafka connector jars **downloaded at build time** so startup never hits the network.
  - **Producer:** slim Python with `tini` as PID 1 (proper signal handling).

`Makefile`: `make help` lists everything; the main targets are `up`, `down`, `clean`, `psql`, `test`, `bench`, `chaos`. Long-running targets run under `caffeinate` because macOS sleep pauses the Docker VM (D-017).

Config: `.env.example` documents every tunable; `pyproject.toml` + `uv.lock` pin all Python dependencies.

---

## Stage 8: Quality (how we *know* it works)

| Test | Command | Question it answers |
|---|---|---|
| Unit tests | `make test` | Do parsing, IDs, cursor logic and DLQ paths behave on nasty edge cases? |
| Producer fault test | `make fault-ingest` | Does ingestion lose events on kill -9 / network loss / restart? |
| Lateness analysis | `make lateness` | How out of order is the data? (sets the watermark) |
| Spot check | `make spot-check` | Do Postgres counts match a naive recount from raw Kafka? |
| Correctness oracle | `make test-correctness` | Are counts *exactly* right with injected duplicates and late events? |
| Chaos | `make chaos` | Do counts stay exact and recover fast when components crash? |
| Benchmark | `make bench` | What latency / throughput / CPU do we get live? |

**The oracle idea, worth stealing:** `tests/correctness/oracle.py` is a simple, slow, pure-Python reimplementation of the *intended* semantics (dedup within watermark, windows, late-drop rule). `run.py`:
1. feeds the same messages to the real pipeline (`dataset.py` adds seeded duplicates and late events to real recorded traffic);
2. computes the expected answer with the oracle;
3. compares every row.

A **negative control** turns dedup off and checks that the comparison *fails*. A test that can't fail proves nothing.

**Chaos** (`scripts/chaos.py`) runs an isolated stack fed by `ingest/replay_server.py`, a fake Jetstream serving recorded traffic. The real producer runs unchanged, but the ground truth is known exactly. It kills and restarts each component 5 times and checks against the oracle after every fault.

**CI** (`.github/workflows/ci.yml`) runs lint/typecheck/unit tests, then records 5 minutes of live data and runs the correctness test and negative control in Docker.

---

## Stage 9: Observability

- **Logs:** every Python process logs one JSON object per line (`ingest/logutil.py`). Filter with `grep '"msg":"stats"'`, or pipe to `jq`.
- **Batch metrics:** `streaming/metrics.py::ProgressRecorder` is a `StreamingQueryListener`. After every micro-batch it inserts a row into `stream_progress` with:
  - input rows, rows/s;
  - batch duration, watermark;
  - state size;
  - **late rows dropped**, **parse failures**;
  - Kafka offsets.
- **End-to-end latency via probes:** you can't time individual events through an aggregation, so the producer injects a fake post every 200 ms with a *unique* hashtag (`__probe_<time>`). Its row's `first_written_at` minus its producer timestamp is the exact time from ingestion to visible-in-Postgres. Probes are excluded from all user-facing views.

```sql
SELECT batch_ts, query_name, num_input_rows, batch_duration_ms, watermark, late_rows_dropped
FROM stream_progress ORDER BY batch_ts DESC LIMIT 5;
SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) FROM probe_latency
WHERE ingest_ts > now() - interval '10 minutes';
```

---

## Follow one post end to end

1. Someone posts "#WorldCup https://bbc.co.uk/sport". Jetstream emits it with `time_us = T`.
2. `producer.ws_loop` receives the frame; `handle_frame` parses it, computes `event_id = sha256(...)[:32]`, and produces it to `jetstream.events` with key = event_id and header `ingest_ts_us`. `CursorTracker.register` notes it as in flight.
3. Kafka stores it in the partition chosen by hashing the key (event_id) and acknowledges. The delivery callback `ack`s it, and the safe cursor can move past `T`.
4. Spark's next micro-batch reads it, parses the JSON, sets `event_time = T`, checks the state store (first time this event_id is seen, so it's kept), and extracts `tags=["worldcup"], domains=["bbc.co.uk"], langs=["en"]`.
5. The 1-minute query increments `(minute containing T, "worldcup")`. The 5-minute query increments 5 overlapping windows for each of the hashtag, the domain and the language.
6. `foreachBatch` upserts the changed rows (full counts) into Postgres in one transaction. Spark then commits the batch in its checkpoint.
7. `trending_hashtags` now includes the new count; Grafana's next refresh shows it.
8. If the producer had crashed after step 2, it would resume from a cursor before `T` and send the post again. Step 4's dedup drops the copy. If Spark had crashed during step 6, it would re-run the batch, and the upsert would write the same counts again.

---

## Suggested learning path

1. Read `ingest/event.py` and `tests/unit/test_event.py` (20 min): identity is everything.
2. Read `ingest/cursor.py` + `tests/unit/test_cursor.py`: at-least-once without loss.
3. Skim `ingest/producer.py` loop by loop.
4. Read `streaming/job.py` top to bottom with the Spark UI open.
5. Read `streaming/sink.py` and `sql/001_aggregates.sql`: why overwrite beats increment.
6. Read `tests/correctness/oracle.py`: the semantics in ~100 lines of plain Python.
7. Read `docs/DECISIONS.md` D-011, D-012, D-018, D-019: the reasoning and the bugs.

**Experiments to try:**
- `docker compose exec -d spark pkill -9 -f streaming.job` (crash the job the way the chaos test does), then watch `docker compose ps` and the Grafana latency panel recover. (`docker compose kill` would count as a manual stop, and the restart policy would not bring it back.)
- Set `WATERMARK_DELAY=10 seconds` in `.env`, then `make clean && make up`. Watch `late_rows_dropped` in `stream_progress` after `docker compose restart producer`.
- See what dedup is worth: `make test-correctness` also runs a negative control with `DEDUP=false` and reports the double-counted rows.
- Change `TRIGGER_INTERVAL=5 seconds` and see latency vs. CPU in `make bench`.
