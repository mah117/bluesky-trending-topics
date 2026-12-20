# Design decisions

Each entry lists the decision, the alternatives considered, and the reason. **[USER]** marks a decision the user made.

## D-001 [USER] Live-only throughput claim
Recon (2026-12-20, ~01:00 UTC) measured ~402 eps unfiltered and ~35 posts/s. The user chose to report the real live rate instead of amplifying recorded traffic. The recorder/replayer is used only for correctness ground truth and chaos tests (at 1×).

## D-002 [USER] PySpark, local mode, local-only deployment; Grafana UI
- **Spark `local[*]` in one container**, not a standalone master/worker. At hundreds of eps the work fits easily in one JVM. Cluster mode would add two more JVMs, RPC and executor scheduling, and slow restarts (a recovery target < 30 s favors one process). The code is cluster-agnostic: changing `--master` is the only difference.
- Grafana runs over Postgres for the demo dashboard.

## D-003 Version pins (verified by running them together, Phase 0)
| Component | Pin | Why |
|---|---|---|
| Kafka | `apache/kafka:4.3.2` | Latest stable patch; KRaft-only (no ZooKeeper). 4.4.0 was days old. |
| Spark / PySpark | `4.3.0` (Scala 2.13), pip wheel | Latest release; supports `dropDuplicatesWithinWatermark` and the RocksDB state store. |
| Kafka connector | `spark-sql-kafka-0-10_2.13:4.3.0` + `kafka-clients:3.9.2`, `commons-pool2:2.13.1` | Exactly the versions in the connector's POM; jars are baked into the image (no runtime `--packages` resolution, which would slow restarts and need network). |
| JRE | Temurin 21 | Supported by Spark 4.x. |
| Python | 3.12 in every image | The official `apache/spark` image ships 3.10; one interpreter everywhere avoids driver/UDF version mismatches, so we build our own Spark image from `python:3.12-slim` + pip `pyspark`. |
| Postgres | `17.12` | Mature; avoids the PG18 data-directory layout change for volumes. |
| Grafana | `13.3.3` | Latest stable. |
| psycopg | 3.3.10 | Fast `executemany` pipeline mode for upserts. |

## D-004 Event identity
Commits: `sha256(did|commit|collection|rkey|rev|operation)[:32]`. Alternatives:
- `time_us`: rejected because each Jetstream instance stamps its own, so failover would create false uniques.
- commit `cid`: rejected because it is absent on deletes.
- `rev` (a repo revision TID, unique per commit within a repo), together with `did`, `rkey` and `operation`, identifies a record operation; 128 bits makes collisions practically impossible.

**Identity/account events: found a bug, measured, and fixed (Phase 2).** The first version used the firehose `seq`. The fault test lost 1,157 identity/account events, and all of them arrived while the producer had failed over to jetstream2.us-west. A side-by-side capture of us-east and us-west showed `seq` matched in **0/701** shared events (each instance reads a different relay), while `time`, `handle`, `active` and `status` matched (699–701/701). The ID is now `did|kind|canonical-json(payload minus seq)`. After the fix the fault test, with a real failover, measured 0 missing.

The ID is the Kafka key, which gives a stable partition, so all copies of an event land in the same partition.

## D-005 Producer resilience
- **Delivery-safe cursor:** each event gets a sequence number. Kafka acks (out of order across partitions) advance a contiguous low-water mark, and only the `time_us` of an event whose predecessors are *all* acked is persisted (atomic tmp+fsync+rename, every 1 s and on shutdown). An alternative is persisting the last-received `time_us`, rejected because a crash could skip events still in the librdkafka queue.
- **Rewind 5 s on resume:** covers clock differences between Jetstream instances (time_us is per-instance) and any in-flight edge. The cost is duplicates, which are expected and removed by event-ID dedup (D-011). Measured: 31–37K duplicate copies across a ~440K-message topic after repeated fault tests.
- **Reconnect:** exponential backoff (1 s → 30 s, ×[0.5,1] jitter, reset after 30 s stable), rotating across the 4 public instances. Ping 10 s / timeout 10 s detects a dead TCP path in ≤ 20 s. `close_timeout=2` (the default 10 s made graceful shutdown take 10.4 s; it now takes 2.5 s).
- **Kafka:** idempotent producer, `acks=all`, lz4, `linger.ms=20`, 256 KB batches. Delivery failures after librdkafka's own retries are re-enqueued, never dropped. A full local queue applies backpressure (poll and retry) instead of raising.
- **Dead letters:** frames that are not JSON or lack `did`/`kind`/`time_us` go to `jetstream.dlq` with an `error` header; counted in the `dlq` stat.
- **Probes:** every 200 ms, with event time pinned to the newest *real* event's `time_us`, so probes never advance the watermark while real data is pending (e.g. during an outage backfill).

## D-006 Kafka topic layout
`jetstream.events`: 6 partitions, keyed by event_id. At ~400 eps one partition would suffice. 6 lets the `local[*]` driver read in parallel (10 cores) without many tiny tasks. Retention is 24 h or 1 GiB/partition (whichever first), so the job can replay a long outage; that is ≈ 6 GiB disk worst case (about 0.23 MB/s raw before lz4). `message.timestamp.type=LogAppendTime` gives a broker-side timestamp for latency decomposition. `jetstream.dlq`: 1 partition, 7 days. Single broker, RF=1: local-only deployment (D-002); this is not HA and is documented as a limit.

## D-007 Hashtag normalization
Sources: `app.bsky.richtext.facet#tag` features plus the record's `tags` array (out-of-text tags), deduplicated per post, so a post counts at most once per tag.
Rules, in order:
1. NFKC (full-width `＃ＴＡＧ` → `#tag`; decomposed accents compose).
2. Remove invisibles U+200B/U+2060/U+FEFF/U+00AD. ZWJ and ZWNJ are **kept** (emoji sequences, Persian).
3. Strip leading `#`, then trailing punctuation (Unicode Po/Pe/Pf/Pi; `_` is Pc and kept).
4. `casefold()` (ß → ss), then NFKC again.
5. Reject empty values, values with whitespace, and values over 640 UTF-8 bytes (lexicon max).

Known limitation: casefold is locale-independent, so Turkish `İ` → `i̇` (with combining dot), distinct from `i`. Tested, documented, accepted. Alternative considered: `lower()`, rejected because it misses ß/ς folding.

## D-008 Link-domain normalization
Sources: facet `#link` URIs plus `app.bsky.embed.external` (also nested in `recordWithMedia`), deduplicated per post.
Rules:
- http(s) only; take the hostname (drops userinfo and port, lowercase); map ideographic dots to `.`; NFKC; strip trailing dot.
- IP literals are kept as-is.
- `xn--` labels are IDNA-decoded to Unicode (`xn--mnchen-3ya.de` ≡ `münchen.de`); undecodable punycode is rejected.
- Reduce to the registrable domain (eTLD+1) with tldextract's **bundled** PSL snapshot (no network at runtime), using **ICANN suffixes only**: `foo.bsky.social` → `bsky.social`, `user.github.io` → `github.io`. Private suffixes would split every handle domain, which is not what "trending domains" means.
- Hosts without a public suffix (`localhost`) are rejected.

Alternative considered: raw host. Rejected because `www.`/`m.`/regional subdomains would split counts.

## D-009 Language normalization
`langs` (≤ 3 per post): primary BCP-47 subtag, lowercase, `_`→`-` (so `en-US`, `en_GB` → `en`), valid only if 2–3 letters; deduplicated per post. Missing, empty or all-invalid → `und`. Multiple languages: the post counts once under **each** listed language, so language counts sum to more than the post count by design.

## D-010 Latency measurement with probes
Each real event's latency can't be attributed in update mode: an emitted row carries a running count, not the events that changed it. So the producer injects a probe every 200 ms with a unique hashtag. Each probe creates its own row in `hashtag_counts_1m`, and `first_written_at` (set once, on INSERT, `clock_timestamp()` inside the batch transaction) − the probe's `ingest_ts` is exactly that event's end-to-end latency. Probes go through the same Kafka topic, parse, dedup, UDF and sink as real posts. They are excluded from the domain/lang/sliding aggregates and from every view. Caveat: `clock_timestamp()` is read before COMMIT; the commit adds the batch's remaining statements (logged as `write_ms`, typically 2–5 ms).

## D-011 Effectively-exactly-once: what is and is not guaranteed
Mechanism:
1. Kafka is a replayable source.
2. Spark writes the offset range of batch N to its checkpoint **before** running it, and the state store version and commit log after.
3. The sink is an idempotent overwrite: `INSERT … ON CONFLICT (window_start, window_end, key) DO UPDATE SET count = EXCLUDED.count`.

In **update** output mode each emitted row holds the *full* running count for its window, so re-running batch N after a crash (same offsets, same restored state) re-writes identical values. Nothing is added twice. Duplicate *events* (Jetstream rewind, producer retries) are removed by `dropDuplicatesWithinWatermark(event_id)`.

Precisely: **for each (window, key), the final Postgres count equals the number of distinct event_ids, among events not dropped as late, whose event time falls in the window.** It is not a transactional exactly-once sink: between a crash and the batch re-run, a row may show the value from the last committed batch (never a larger, double-counted one). Each batch's rows are written in one Postgres transaction, so a batch is never half-visible.

Alternatives considered:
- Append mode: final-only rows, but output delayed by window + watermark (minutes), which breaks the latency target.
- Batch-id bookkeeping table with additive upserts (`count = count + EXCLUDED.count`): also exactly-once, but more machinery for no gain with full-count rows.

## D-012 Watermark delay: 2 minutes (from measured lateness)
`scripts/lateness_analysis.py` (results in `docs/results/phase3_lateness.json`):
- **Jetstream delivery order:** 75,466 events, **0** out of order (time_us is server-assigned and monotonic per instance).
- **Kafka arrival order** (546,453 first copies, including all Phase 2 fault tests): p50 0.01 s, p99 18.1 s, p99.9 24.9 s, **max 31.5 s**; 13 first copies > 30 s, 0 > 60 s.

Root cause of the tail: after an outage the producer replays the backlog (outage + 5 s rewind) in ~1 s, and since events are spread over 6 partitions, one partition's batch can be appended carrying events ~30 s newer than another partition's batch appended in the same millisecond. If a Spark micro-batch boundary falls between the two appends, the watermark jumps and genuinely new events would be dropped. The old 30 s delay was below the measured max. Spark's own counter showed 0 late-dropped rows over 631K rows, but that was luck, not design.

Choice: **2 minutes**, ~4× the observed worst case. Cost: in update mode the delay does not delay output, it only extends state retention (dedup ids for 2 min ≈ 50K rows at 400 eps; windows evicted 2 min after they close). Documented limit: a producer outage longer than ~2 min could still lose backfilled events at a partition boundary; any such drop is counted in `stream_progress.late_rows_dropped`, never silent.

## D-013 Window sizes
- **Tumbling 1 min (hashtags):** the finest granularity at which tags are still statistically meaningful at ~35 posts/s; it also carries the latency probes.
- **Sliding 5 min / 1 min slide (hashtags, domains, languages):** 5 min smooths per-minute noise (a typical top tag has ~5–25 posts/min); a 1 min slide refreshes "trending" every minute and allows minute-over-minute velocity. Each event lands in 5 windows: 5× state, trivial at this rate.

## D-014 Two streaming queries in one driver
`hashtags_1m` and `sliding_5m` each read Kafka and dedup independently (two checkpoints). Spark cannot run two windowed aggregations with different window specs in one query. Two queries in one JVM share the restart (one container, one recovery) and double only the Kafka read, which is negligible at ~0.25 MB/s.

## D-015 Oversize frames (bug found live)
A real Jetstream frame exceeded Kafka's default 1 MB limit. `produce()` raised, the producer crashed, resumed from its cursor (before the frame) and crashed again: a crash loop (6 restarts, a ~2.5 min outage). Fix:
- Limits raised to 4 MiB end to end (broker `message.max.bytes`, topic `max.message.bytes`, producer `message.max.bytes`); legitimate large records fit.
- Anything above that goes to the DLQ as a small metadata summary (did, kind, collection, rkey, rev, size) with `error=oversize`, counted in the `oversize` stat. Its cursor slot is acknowledged so it never blocks the cursor.
- A broker-side `MSG_SIZE_TOO_LARGE` in the delivery callback takes the same path (re-enqueueing it would loop forever).
- Malformed frames sent to the DLQ are truncated to 64 KiB (`original_size` header).

The ~2.5 min outage also tested D-012 for real: catch-up batches of 199,996 rows, and Spark recorded **0** late-dropped rows.

## D-016 Correctness methodology
- **Isolated stack:** compose project `bsky-test` (own ports and volumes) beside the live stack; smaller memory limits via `tests/correctness/test.env`. The first attempt ran with full limits and pushed the 8 GB Docker VM into an unresponsive state; the VM was raised to 10 GB and the test stack slimmed to ~3 GB.
- **Paced phase 1 (20× real time):** production at full speed into 6 partitions creates partition skew (D-012) that would make Spark's legitimate drops depend on batch timing. At 20× with `linger.ms=5`, skew is about 0.1 s of event time, far below the margin. 20× is used **only for correctness**, never as a throughput claim (D-001).
- **Two phases** make beyond-watermark drops deterministic: phase 2 is sent only after both queries have committed offsets equal to the topic end.
- **Shared normalization:** the oracle reuses `streaming.parsing` (unit-tested separately). It independently re-implements dedup, lateness, window assignment and counting.

## D-017 Host sleep, not memory, froze the Docker VM
Twice, every `docker` call hung mid-test. The first time I attributed it to memory (two stacks in an 8 GB VM), raised the VM to 10 GB and slimmed the test stack. The second hang happened anyway, and the evidence pointed elsewhere:
- OrbStack's VM log stopped with no OOM or panic.
- The host had 55% free memory.
- The OrbStack helper sat at 0% CPU.
- `pmset -g log` showed `Entering DarkWake state due to 'Idle Sleep'` at the exact minute the log stopped.

macOS suspends the VM in DarkWake while host-side test drivers keep running. Fix: the long-running make targets run under `caffeinate -dimsu` (no-op where caffeinate is absent), which holds the machine awake for that process only. Results from the run disrupted by sleep were discarded, not reported.

## D-018 Chaos methodology and the recovery-time definition
- **Source:** `ingest.replay_server`, a Jetstream-compatible websocket server that serves a real recording at 1× real time, rewrites `time_us` onto the wall clock, and honors `?cursor=` like Jetstream. The **unmodified producer** (cursor file, 5 s rewind, probes) reads from it, so killing it mid-batch exercises the real recovery path while the event set is known exactly.
- **Faults (round-robin, 45 s apart, 5 trials each):** `pkill -9` of the Spark driver (the container exits and the restart policy restarts it), `docker compose restart kafka`, `docker compose restart postgres`, and `pkill -9` of the producer.
- **Recovery time** = `first_written_at` of the first probe **created after the fault command returned**, minus the fault start. The first version counted probes created after fault *start*. A Kafka restart then "recovered" in 0.61 s, because a probe produced before the broker finished shutting down was written; that number was an artifact and was discarded. Counting from command completion includes the restart's own duration, which is the honest end-user view.
- **Correctness:** after every trial, all windows the watermark has closed must equal the oracle. At the end, once the job has consumed the whole topic, every row must.

## D-019 Lost updates from a shared sink connection (found by chaos)
**Symptom:** the first full chaos run was correct through trial 5. After the second `postgres_restart` (trial 6), closed windows started to diverge from the oracle: 1,370 → 3,804 mismatched rows, all *under*-counted. A producer kill in that run also took 60.25 s to recover.

**Root cause:** both streaming queries shared one `PostgresSink`, i.e. one psycopg connection, and Spark runs their `foreachBatch` functions concurrently. When the two batches overlapped, psycopg turned the second `transaction()` into a SAVEPOINT inside the first. That batch's "commit" only released the savepoint, so Spark committed its offsets. When the Postgres restart then killed the outer transaction, the inner batch's rows were rolled back. That is a lost update behind a committed offset, which breaks D-011. The `OutOfOrderTransactionNesting` error raised on the next overlap crashed both queries. The 60 s producer recovery was the Spark side restarting from that crash, not the producer: it reconnected with its cursor ~4 s after the kill.

**Fix:**
- One sink, and therefore one connection, per query.
- Each sink serializes its writes with a lock.
- `_connection()` refuses to start a batch unless the connection is IDLE (outside any transaction), so a misuse fails loudly instead of nesting silently.

All earlier results (Phase 5 correctness, live runs) used the same code. Phase 5 passed because its paced replay never overlapped a Postgres failure with concurrent batches, and the bug needs a connection failure during an overlap to lose data. Correctness was re-verified after the fix (Phase 6 rerun; Phase 5 rerun before release).

## D-020 Tuning: 2 shuffle partitions, trigger stays at 0 s
Each configuration was benchmarked for 10 minutes on live Jetstream with `make bench` (clean stack, 2 min warm-up). Raw data is in `docs/results/bench/`.

| Run | Trigger | Shuffle | eps | p50 ms | p95 ms | p99 ms | Spark CPU mean | Lag median / max |
|---|---|---|---|---|---|---|---|---|
| 01 baseline | 0 s | 4 | 380.2 | 491.0 | 861.2 | 1039.5 | 254.6% | 188.5 / 914 |
| 02 | 0 s | 2 | 365.2 | 462.5 | 863.7 | 1092.5 | 175.1% | 157.5 / 421 |
| 03 | 1 s | 2 | 352.4 | 805.3 | 1312.7 | 1499.7 | 65.5% | 329.5 / 1042 |

- **2 shuffle partitions** give the same latency (p95 within 3 ms) with 31% less CPU. At about 380 eps, each micro-batch's aggregation is tiny, so the per-task overhead of 4 partitions was pure cost. Adopted as the default.
- **A 1 s trigger** cuts CPU by a further 63%, but raises p50 by 343 ms and p95 by 449 ms: each event now waits for the next trigger boundary as well as the batch. It still meets p95 < 3 s. The default stays at 0 s (latency first, and 175% CPU fits in the 10-core VM). `TRIGGER_INTERVAL=1 second` is documented as the low-CPU setting.
- Event rates differ across runs because the runs are sequential on live traffic: the firehose itself varied. The rate is an input here, not a result of tuning.
