# SPEC: Acceptance criteria and how each is measured

All numbers in RESULTS.md must come from the procedures below and be reproducible with the
listed `make` target. All timestamps are taken on one host (Docker VM on the same Mac),
so producer, Spark and Postgres share a clock; no cross-machine skew is involved.

## Definitions

| Term | Definition |
|---|---|
| **event** | One JSON message received from the Jetstream websocket (`kind` ∈ commit/identity/account), all collections, no `wantedCollections` filter. |
| **event_id** | `sha256(did\|commit\|collection\|rkey\|rev\|operation)[:32]` for commits; `did\|kind\|seq` for identity/account (D-004). Kafka message key. |
| **event time** | Jetstream `time_us` (server-assigned µs). Never `createdAt` (client-supplied, untrusted). |
| **ingest_ts** | `time.time_ns()//1000` taken by the producer when the websocket frame is received (probes: when created, immediately before `produce`). Carried as Kafka header `ingest_ts_us`. |
| **row write time** | `updated_at = clock_timestamp()` set by the Postgres upsert inside the foreachBatch transaction. |
| **probe** | Synthetic post produced by the producer every 200 ms with a unique hashtag `__probe_<seq>` (D-010). It travels Kafka → Spark → Postgres like any post. |

## C1: Throughput (claim relaxed per user decision 2026-12-20)
*Original:* 1K+ events/sec. *Decision:* claim only the **live** rate; no amplified replay numbers.
- **Measure:** the producer logs `events_in` every 10 s; `make bench` also samples the Kafka topic end offsets every 10 s. Throughput = Δ(end offsets) / Δt over the run, reported as median and max of 10 s buckets, plus the whole-run average.
- **Pipeline keeps up:** Spark's `numInputRows/s` ≈ producer rate, and consumer lag (end offset − committed Spark offset) is bounded (no monotonic growth) over the run.
- **Pass:** the stated number is exactly what was measured live. 1K+ is claimed only if a live run measures it.

## C2: Duplicates and late events
- **Ground truth:** a recorded live slice (`make record`) replayed into a dedicated topic with **injected** faults: (a) D exact duplicates (same event_id, same payload), (b) L1 events late by less than the watermark delay, (c) L2 events late by more than the watermark delay, after the watermark has advanced past their window.
- **Oracle:** pure Python over the replayed sequence. It dedups by event_id, drops events whose event time is below the watermark at arrival (computed with the same rule Spark uses: `max_event_time_seen − delay`, advanced per micro-batch, so the oracle replays batch boundaries recorded by the job) and counts per (window, key).
- **Measure:** `double_counted_rows = #rows where pg.count > oracle.count`; `undercounted_rows` likewise; `missing_rows`/`extra_rows`.
- **Pass:** double_counted_rows = 0 (measured), all other diffs = 0; the report lists the L2 events dropped and why.

## C3: Effectively-exactly-once and recovery < 30 s
- **Faults (`make chaos`), ≥ 5 trials each:** `kill -9` of the Spark driver JVM, `docker restart kafka`, `docker restart postgres`, `kill -9` of the producer.
- **Recovery time:** `t_recover − t_fault`, where `t_fault` is the wall time the fault command is issued and `t_recover` is the Postgres `updated_at` of the first probe row **created after t_fault** to appear. Reported per fault type: median and worst.
- **Correctness after faults:** chaos runs on the replayed ground-truth slice; after each fault, once the input is fully consumed, the Postgres aggregates must equal the oracle (zero double-counted rows, no missing rows).
- **Pass:** worst-case recovery < 30 s for every fault type, and an oracle match after every trial.

## C4: Sliding aggregates, one-command stack, p95 latency < 3 s
- **Aggregates:** hashtags (tumbling 1 min and sliding 5 min/1 min), link domains (sliding 5 min/1 min), languages (sliding 5 min/1 min), each in its own upsert table; spot-checked against raw records.
- **One command:** from a clean clone, `docker compose up -d` (or `make up`) brings every service healthy and data flowing without manual steps.
- **Latency:** for each probe, `latency = row write time − ingest_ts` of the probe's own row (the first write of that row). Over a ≥ 10 min live run (`make bench`): report p50/p95/p99/max and the count of probes. Probes that never appear count as failures, not as missing data.
- **Pass:** p95 < 3000 ms.
